# Implementation plan

## Audited baseline

The starting commit was `34aff94559c772620bc60ae7a12ea4be3ae43c63`. The
repository contained the original README, a detailed design handoff, license
provenance and scope notices, and a source-only license workflow. It had no
Python package, `pyproject.toml`, lockfile, mise configuration, tests, package
CI, or release-validation workflow. No implementation, GitHub release, tag, or
published package was found. Existing work was preserved.

The handoff remains the product behavior specification. This plan reconciles
its historical packaging examples with the current PySparky decisions: Python
3.10+, MIT for original repository work, mise plus native uv, and no mandatory
runtime dependencies. PySpark is available as the `spark` optional extra for
local use and can be supplied by a managed runtime. No PySparky base or Data
Quality dependency is introduced.

## Dependency-ordered work

| Task | Scope | Depends on | Status |
| --- | --- | --- | --- |
| PIPE-001 | Package metadata, source layout, toolchain, lock, clean import test, pinned CI, and MIT artifact gate | Workspace audit and shared workflows | Complete; merged to `main` at `a2c83e8` |
| PIPE-002 | Shared immutable node model, function signature validation, graph construction, dependency resolution, cycle detection, pruning, and pure unit tests | PIPE-001 | Complete; merged to `main` at `1b99eea` |
| PIPE-003 | `ColumnPipeline`, public Spark Column behavior, dependency-level `withColumns` grouping, output and collision semantics, local Spark tests | PIPE-002 | Complete; merged to `main` at `9ce8b03` |
| PIPE-004 | `DataFramePipeline`, external inputs/default precedence, selected execution, object reuse, error chaining, local Spark tests | PIPE-002 | Complete; merged to `main` at `8d9b072` |
| PIPE-005 | Inspection, lineage, deterministic versioned JSON, Mermaid export, and composed-pipeline coverage | PIPE-003, PIPE-004 | Complete; merged to `main` at `97ccea2` |
| PIPE-006 | Examples, user docs, reproducible benchmarks, supported runtime matrix, clean wheel checks, and release evidence | PIPE-005 | In progress; issue #13 |

PIPE-003 and PIPE-004 proceed independently after the shared graph contract
is stable. Neither is a scheduler. Spark owns distributed execution;
`ColumnPipeline` constructs native DataFrame plans and `DataFramePipeline`
invokes graph functions on the driver.

## Verification and release boundaries

The bootstrap CI covers Python 3.10.22 and 3.11.18 with the tested Spark 3.5.8
runtime. The optional `spark` extra is pinned to 3.5.8 until additional tuples
pass. CI validates the environment and package import boundary; it does not
claim that pipeline features are implemented or compatible yet. Feature
support must be backed by local Spark tests and the exact CI tuples recorded
for that feature.

The base wheel must import without importing PySpark. The only planned direct
runtime dependency is PySpark, declared under the optional `spark` extra. Keep
the implementation standard-library-first and avoid private Spark/JVM APIs,
implicit sessions, hidden actions, cache behavior, external services, and
third-party graph engines.

PIPE-002 documents the internal graph contract in
[`graph-model.md`](graph-model.md). It uses `graphlib.TopologicalSorter` and
keeps registered callables separate from execution. PIPE-003 and PIPE-004 add
the `ColumnPipeline` and `DataFramePipeline` APIs; their execution and
side-effect boundaries are documented in
[`column-pipeline.md`](column-pipeline.md) and
[`dataframe-pipeline.md`](dataframe-pipeline.md). PIPE-005 adds metadata-only
inspection and export methods described in [`inspection.md`](inspection.md).
PIPE-006 adds runnable examples, an installed-wheel smoke job, a measured
benchmark, and release readiness docs. PyPI publication remains gated on
verified project ownership and trusted-publisher access.

The original README image remains excluded from the MIT license scope until
source and rights are confirmed. No package release or tag is part of PIPE-001.
Verify PyPI project-name ownership and authorized publisher access before any
release; release validation checks artifacts but never publishes them.
