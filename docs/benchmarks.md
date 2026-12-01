# Reproducible benchmark

Run the benchmark with a local Spark runtime:

```bash
uv run --locked --extra spark python benchmarks/benchmark_pipeline.py \
  --rows 10000 --columns 200 --warmups 1 --iterations 5
```

The script uses Spark `local[1]` and a synthetic `range` DataFrame. It reports
median timings and raw samples for ColumnPipeline graph construction,
dependency resolution, lazy plan construction, and a separate Spark action. It
compares plan construction and Spark action time with a native `withColumns`
projection that produces the same 200 independent derived columns. The output
records Python, PySpark, Spark, Java, master, row/column counts, warmups, and
trial count as JSON.

The pipeline projection-level count is the number of topological levels (and
therefore the number of `withColumns` calls this implementation makes). The
native example uses one `withColumns` call. This is a count of API calls made
by the two implementations, not a claim about Spark's optimized physical
plan.

Spark action timings include local execution and should be read separately
from driver-side graph and plan timings. Results depend on the machine, JVM,
Spark startup state, row count, and trial settings. The benchmark makes no
general speedup claim; the library's value is composable graph management and
predictable inspection.

## Sample run

One local run on 2026-12-01 used CPython 3.11.18, PySpark/Spark 3.5.8,
Temurin 17.0.21.1+2, `local[1]`, 10,000 rows, 200 derived columns, one warmup,
and three timed iterations. The medians were:

| Measurement | ColumnPipeline | Native `withColumns` |
| --- | ---: | ---: |
| Graph construction | 3.97 ms | — |
| Dependency resolution | 3.94 ms | — |
| Lazy plan construction | 1,051.51 ms | 385.67 ms |
| Spark action | 236.32 ms | 202.68 ms |

These are environment-specific observations from a single run. In this sample,
ColumnPipeline's graph and planning work adds measurable driver-side overhead;
the numbers do not establish a general performance relationship. Re-run the
script on the target environment before drawing conclusions.
