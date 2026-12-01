# pysparky-pipeline
Build a lightweight, declarative, PySpark-native pipeline library that
constructs executable dependency graphs from ordinary Python functions.

<img width="1179" height="1329" alt="image" src="https://github.com/user-attachments/assets/499c51b3-24f0-4435-a06b-a2bf9066dd09" />

## Project status

This repository contains the package foundation, shared Spark-independent
dependency graph, `ColumnPipeline`, and `DataFramePipeline`. The
[implementation plan](docs/implementation-plan.md) records the staged work;
the [graph model](docs/graph-model.md) describes dependency semantics;
[`ColumnPipeline`](docs/column-pipeline.md) documents native Spark column
composition; [`DataFramePipeline`](docs/dataframe-pipeline.md) documents
driver-side DataFrame composition; [graph inspection](docs/inspection.md)
documents lineage and deterministic exports. The full
[design handoff](handoff.md) describes the product contract.

The base distribution does not require PySpark. The optional `spark` extra
currently pins the tested PySpark 3.5.8 runtime for local development. Managed
Spark applications can provide their existing runtime without installing that
extra. The implementation is not yet available from PyPI; no release has been
published.

## License

The original PySparky README and handoff are licensed under the MIT License;
see [LICENSE](LICENSE). The externally hosted image embedded above is excluded
from this grant pending source and rights confirmation. See
[PROVENANCE.md](PROVENANCE.md) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md)
for scope details.
