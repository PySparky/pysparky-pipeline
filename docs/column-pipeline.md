# ColumnPipeline

`ColumnPipeline` composes ordinary Python functions that return native PySpark
`Column` expressions. Function names are output column names; parameter names
refer to either registered function outputs or top-level columns in the input
DataFrame.

```python
from pyspark.sql import Column
from pysparky_pipeline import ColumnPipeline


def speed_ms(speed_kmh: Column) -> Column:
    return speed_kmh / 3.6


def distance_m(speed_ms: Column, duration_s: Column) -> Column:
    return speed_ms * duration_s


def distance_km(distance_m: Column) -> Column:
    return distance_m / 1000


pipeline = ColumnPipeline([distance_km, speed_ms, distance_m])
result = pipeline.transform(df, outputs=["distance_km"])
```

Function registration order does not affect dependency resolution. The
pipeline rejects default parameters, positional-only parameters, `*args`, and
`**kwargs`. Type annotations are optional; they do not determine dependencies.

## Lazy planning

The pipeline validates required source columns and selected output names with
Spark's analyzer before calling any selected node. Its schema-only validation
projections check the same name-resolution rules used by the Spark session;
they do not run a distributed job. Each selected function runs once on the
driver to construct a `Column`; Spark evaluates the returned plan only when the
caller requests an action. The pipeline groups independent nodes into one
[`DataFrame.withColumns`](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.withColumns.html)
call per topological level. A node in a later level can refer to output columns
created in earlier levels.

Functions should return expressions and avoid driver-side effects. The library
does not call `collect`, `count`, `show`, `toPandas`, `cache`, or `persist`, and
does not create a `SparkSession`. Exceptions raised by a node are wrapped in
`NodeExecutionError` with the original exception chained as the cause. A return
value that is not a PySpark `Column` raises `InvalidNodeOutputError`.

## Outputs and columns

- If `outputs` is omitted, every registered node is included in deterministic
  topological order.
- If outputs are supplied, only those nodes and their transitive registered
  dependencies are evaluated.
- Original columns stay in their input order. Explicit outputs are appended in
  the order requested; intermediate nodes are omitted unless requested.
- An empty output list returns the same DataFrame object without building a
  plan.
- A selected output may not replace a source column. Duplicate/ambiguous source
  names, derived names that collide under Spark's configured case resolver, and
  duplicate requested outputs raise `DuplicateOutputError`; column ambiguity
  and collisions raise `ColumnConflictError`.
- Unmatched parameters are required source columns. Missing names raise
  `MissingDependencyError` before any selected function runs.
- Column parameters address top-level names. Nested-field references and
  replacement policies are not supported.

The Spark session's `spark.sql.caseSensitive` setting governs analyzer checks
for source and output-name conflicts. `Column` expressions retain Spark's SQL
NULL semantics; the pipeline does not fill or reinterpret NULL values.

See [`graph-model.md`](graph-model.md) for dependency and pruning rules. Local
Spark tests use synthetic data and do not connect to external services.
