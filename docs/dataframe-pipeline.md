# DataFramePipeline

`DataFramePipeline` executes ordinary Python functions that return native
PySpark `DataFrame` objects. Function names are graph node names, and parameter
names refer either to another registered function or to a value supplied in
`inputs`.

```python
from pyspark.sql import DataFrame, functions as F
from pysparky_pipeline import DataFramePipeline


def source(data: DataFrame) -> DataFrame:
    return data.filter(F.col("active"))


def with_total(source: DataFrame, tax_rate: float = 0.1) -> DataFrame:
    return source.withColumn("total", F.col("amount") * (1 + tax_rate))


pipeline = DataFramePipeline([with_total, source])
result = pipeline.execute(inputs={"data": input_df})["with_total"]
```

Function registration order does not affect execution order. The graph
recognizes dependencies by matching a parameter name with a registered
function name. Other parameters are external inputs. Type annotations are
optional and do not affect dependency resolution.

## Selection and results

- With `outputs=None`, every registered node runs and the returned dictionary
  follows deterministic topological order.
- With an explicit output iterable, only those nodes and their transitive
  registered dependencies run. The result contains only requested outputs,
  in the order supplied.
- Duplicate and unknown outputs fail before any node function runs. An empty
  selection returns `{}` without importing PySpark or running a function.
- Each selected node runs once per call. Dependents receive the same Python
  `DataFrame` object produced by a shared upstream node.
- A pipeline can be executed repeatedly with new external input values; it
  does not retain results between calls.

## External inputs and defaults

Pass runtime values as a mapping from parameter names to objects. Values can
include DataFrames, Spark sessions, configuration objects, or ordinary Python
values. Required inputs for the selected graph are checked before any selected
node runs. Optional parameters use their Python defaults when no input value is
provided; an explicit input, including `None`, overrides that default.

A registered dependency always takes precedence over a Python default with the
same parameter name. Input keys that match any registered node are rejected so
they cannot silently replace graph results. Unknown external input names are
also rejected. A mapping may include recognized external inputs used only by
unselected branches, which makes it possible to reuse an input mapping for
different output selections.

## Execution boundary and errors

Functions run on the driver in deterministic topological order. PySpark owns
distributed execution. This package does not create a `SparkSession`, start
threads, schedule tasks, call DataFrame actions, or cache/persist intermediate
results. A node can still perform its own actions or side effects, so nodes
should normally return transformations and leave actions to the caller.

`DataFramePipeline` imports PySpark only when a non-empty selection is
executed. The base package can therefore be imported and graph metadata
constructed in environments without Spark. Install the optional `spark` extra
for local development or use the PySpark runtime supplied by a managed Spark
application.

Missing required inputs raise `MissingDependencyError`; invalid or shadowing
input names raise `InvalidExecutionInputError`. A node exception is wrapped in
`NodeExecutionError` with its original exception chained as the cause. A node
that returns an object other than `pyspark.sql.DataFrame` raises
`InvalidNodeOutputError`.

`DataFramePipeline` composes with `ColumnPipeline`: a node can pass its input
DataFrame to `ColumnPipeline.transform` and return the resulting lazy plan.
See [`column-pipeline.md`](column-pipeline.md) for column-level expression and
Spark name-resolution behavior. Local tests use synthetic data only.
