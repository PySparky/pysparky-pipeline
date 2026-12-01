Engineering Handoff: PySparky Pipeline

Current maintainer reconciliation — 2026-12-01

This handoff records the original design intent. The following confirmed
ecosystem decisions supersede conflicting historical examples below: Python
3.10 or newer; MIT for original PySparky code and documentation, subject to
provenance; native mise and uv tooling; no mandatory runtime dependency; and
PySpark available through an optional `spark` extra for local use. The package
remains independent of other PySparky libraries. See
`docs/implementation-plan.md` for the reconciled implementation sequence and
current completion state.

1. Project Overview

Project name: PySparky Pipeline
Repository: PySparky/pysparky-pipeline
Python package: pysparky-pipeline
Import namespace: pysparky_pipeline

Build a lightweight, declarative, PySpark-native pipeline library that automatically constructs executable dependency graphs from ordinary Python functions.

The project is inspired by Apache Hamilton’s function-to-DAG architecture but deliberately focuses on Apache Spark rather than supporting multiple computation engines.

The objective is not to replicate Hamilton in its entirety. It is to provide the most valuable parts of its programming model using only PySpark and the Python standard library.

Turn ordinary PySpark functions into declarative, executable data graphs without introducing another computation engine or orchestration platform.

⸻

2. Project Context

PySparky currently maintains the following repositories:

Repository	Responsibility
pysparky-pyspark-helper	Reusable PySpark functions and transformations
pysparky-data-quality	PySpark-native data quality framework
pysparky-pipeline	Declarative pipelines, dependency resolution and lineage

The existing pysparky-pyspark-helper package has accumulated a broad range of functionality and dependencies. There are plans to modularise it in the future.

That refactoring is explicitly outside the scope of this project.

The new library must:

* Be developed in a separate repository.
* Have its own release lifecycle.
* Not depend on pysparky-pyspark-helper.
* Not depend on pysparky-data-quality.
* Not require modifications to either existing repository.
* Remain compatible with ordinary PySpark functions from both libraries.

Future integrations should be composable and optional.

⸻

3. Design Philosophy

3.1 Core principles

* PySpark-native: Use native Spark DataFrames and Column expressions.
* Standard-library-first: Avoid unnecessary third-party dependencies.
* Function-driven: Ordinary Python functions are the building blocks.
* Declarative: Describe dependencies rather than execution order.
* Composable: Functions remain independently reusable and testable.
* Non-invasive: Do not monkey-patch PySpark.
* Lazy by default: Preserve Spark’s existing lazy evaluation model.
* Portable: Run inside existing Spark applications without additional infrastructure.
* Inspectable: Make dependency graphs accessible to humans, tools and AI agents.

3.2 Architectural boundaries

PySparky Pipeline must not become another distributed computation engine.

Apache Spark already provides:

* Logical and physical execution plans
* Catalyst Optimizer
* Distributed computation
* DAG scheduling
* Adaptive Query Execution
* Partition management
* Data caching and persistence

PySparky Pipeline operates above these capabilities.

flowchart TD
    A[Python Business Logic]
    B[PySparky Pipeline]
    C[Dependency Graph]
    D[Native PySpark Transformations]
    E[Spark Logical Plan]
    F[Catalyst Optimizer]
    G[Spark Execution Engine]
    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G

PySparky Pipeline defines what to compute.

Apache Spark determines how to compute it.

⸻

4. Dependency Policy

PySpark is the only direct third-party runtime dependency, and is optional for
applications where Spark is provided by the host runtime. The base package has
no mandatory runtime dependencies.

[project]
name = "pysparky-pipeline"
requires-python = ">=3.10"
dependencies = []

[project.optional-dependencies]
spark = ["pyspark==3.5.8"]

The optional extra pins the tested local runtime during the package foundation
phase. Widen it only after additional supported PySpark tuples pass CI.

Prefer the following Python standard-library modules:

Module	Responsibility
inspect	Function signature inspection
graphlib	Topological sorting and cycle detection
dataclasses	Node and graph metadata
typing	Type annotations
json	Graph serialization
logging	Diagnostics
collections	Graph traversal and dependency management

Do not introduce the following runtime dependencies:

* Apache Hamilton
* Pandas
* NumPy
* NetworkX
* Ray
* Dask
* Pydantic
* Graphviz
* Airflow
* Kedro
* Dagster

Development dependencies such as pytest, Ruff and build tools are permitted.

PySpark may introduce its own transitive dependencies. The objective is zero additional runtime dependencies beyond those required by PySpark itself.

Compatibility targets

Initially target:

* PySpark 3.3
* PySpark 3.5
* PySpark 4.x, subject to compatibility testing
* Python 3.10 and later, using Python versions supported by the corresponding Spark release

Avoid private JVM interfaces and undocumented PySpark internals.

⸻

5. Core Architecture

flowchart TD
    A[Python Functions]
    B[Function Introspection]
    C[Graph Model]
    D[Dependency Resolver]
    E[Execution Planner]
    A --> B
    B --> C
    C --> D
    D --> E
    E --> F[ColumnPipeline]
    E --> G[DataFramePipeline]
    F --> H[PySpark Column Expressions]
    G --> I[PySpark DataFrames]
    H --> J[Apache Spark]
    I --> J
    C --> K[Lineage]
    C --> L[JSON Export]
    C --> M[Mermaid Export]

Both pipeline types should share a common graph model and dependency resolution implementation.

Do not develop two independent DAG engines.

⸻

6. Feature A: ColumnPipeline

6.1 Objective

Allow users to define derived columns as ordinary Python functions.

The function name represents the output column, while its parameter names represent upstream column dependencies.

Example

from pyspark.sql import Column
def speed_ms(speed_kmh: Column) -> Column:
    return speed_kmh / 3.6
def distance_m(
    speed_ms: Column,
    duration_s: Column,
) -> Column:
    return speed_ms * duration_s
def distance_km(distance_m: Column) -> Column:
    return distance_m / 1000

Pipeline construction:

from pysparky_pipeline import ColumnPipeline
pipeline = ColumnPipeline([
    distance_km,
    speed_ms,
    distance_m,
])

Execution:

result = pipeline.transform(
    df,
    outputs=["distance_km"],
)

The functions can be registered in any order.

The library automatically resolves their dependencies.

flowchart TD
    A[speed_kmh]
    B[duration_s]
    C[speed_ms]
    D[distance_m]
    E[distance_km]
    A --> C
    C --> D
    B --> D
    D --> E

6.2 Compilation strategy

Use native Spark Column expressions and DataFrame transformations.

The example above should produce a plan equivalent to:

from pyspark.sql import functions as F
result = (
    df
    .withColumns({
        "speed_ms": F.col("speed_kmh") / 3.6
    })
    .withColumns({
        "distance_m": (
            F.col("speed_ms") * F.col("duration_s")
        )
    })
    .withColumns({
        "distance_km": F.col("distance_m") / 1000
    })
    .select(*df.columns, "distance_km")
)

Use DataFrame.withColumns() to group independent derived columns at the same dependency level.

For example:

def speed_ms(speed_kmh: Column) -> Column:
    return speed_kmh / 3.6
def duration_min(duration_s: Column) -> Column:
    return duration_s / 60
def distance_m(
    speed_ms: Column,
    duration_s: Column,
) -> Column:
    return speed_ms * duration_s

The execution planner should generate:

flowchart LR
    A[Source DataFrame]
    B["Level 1: speed_ms, duration_min"]
    C["Level 2: distance_m"]
    D[Result DataFrame]
    A --> B --> C --> D

Columns that depend on one another must not be placed into the same withColumns() operation.

This approach reduces unnecessary projection layers without replacing Spark’s optimizer.

6.3 Selective execution

Users must be able to request specific outputs.

pipeline.transform(
    df,
    outputs=["distance_km"],
)

Only the requested output and its transitive dependencies should be evaluated.

Unrelated functions must not be invoked.

This is dependency-graph pruning, not Spark-level partition pruning.

6.4 Output semantics

Define predictable defaults:

* If outputs is omitted, generate all registered derived columns.
* If outputs is supplied, generate only the required dependency subgraph.
* Preserve all original input columns.
* Append requested derived columns in the requested order.
* Do not expose intermediate derived columns unless explicitly requested.
* Reject output names that collide with source columns in the initial release.
* Reject duplicate function names and ambiguous column references.
* Support an empty output list by returning the original DataFrame unchanged.

The initial implementation should support unambiguous top-level column names.

Nested-field references and column replacement policies can be introduced later.

6.5 Spark execution guarantees

The library itself must not call:

df.collect()
df.count()
df.toPandas()
df.cache()
df.persist()
df.show()

It must not automatically trigger Spark actions or materialize intermediate DataFrames.

User-defined functions may explicitly perform actions, but such behaviour falls outside the pipeline’s lazy-transformation guarantee.

⸻

7. Feature B: DataFramePipeline

7.1 Objective

Support dependency graphs between entire Spark DataFrames.

Unlike ColumnPipeline, DataFramePipeline can express joins, aggregations, filtering, window operations and other dataset-level transformations.

Example

from pyspark.sql import DataFrame, SparkSession
def telemetry(spark: SparkSession) -> DataFrame:
    return spark.table("raw.telemetry")
def vehicles(spark: SparkSession) -> DataFrame:
    return spark.table("raw.vehicles")
def enriched(
    telemetry: DataFrame,
    vehicles: DataFrame,
) -> DataFrame:
    return telemetry.join(
        vehicles,
        on="vehicle_id",
        how="left",
    )
def summary(enriched: DataFrame) -> DataFrame:
    return (
        enriched
        .groupBy("vehicle_id")
        .count()
    )

Pipeline:

from pysparky_pipeline import DataFramePipeline
pipeline = DataFramePipeline([
    telemetry,
    vehicles,
    enriched,
    summary,
])
results = pipeline.execute(
    outputs=["summary"],
    inputs={"spark": spark},
)
summary_df = results["summary"]
flowchart TD
    A[SparkSession]
    B[telemetry]
    C[vehicles]
    D[enriched]
    E[summary]
    A --> B
    A --> C
    B --> D
    C --> D
    D --> E

7.2 External inputs

DataFramePipeline should support externally supplied:

* SparkSession instances
* DataFrames
* Configuration values
* Strings and numerical parameters
* Other ordinary Python objects

Example:

def filtered(
    telemetry: DataFrame,
    minimum_speed: float,
) -> DataFrame:
    return telemetry.filter(
        telemetry.speed > minimum_speed
    )
results = pipeline.execute(
    outputs=["filtered"],
    inputs={
        "telemetry": telemetry_df,
        "minimum_speed": 30.0,
    },
)

Every required external input must be validated before invoking any nodes in the requested execution subgraph.

External inputs must not silently override registered node names.

7.3 Execution model

Execute graph nodes on the Spark driver in deterministic topological order.

Each required node should be invoked at most once per pipeline execution.

Reuse the resulting Python object when multiple downstream nodes depend on the same upstream node.

Important distinction:

Reusing a DataFrame object does not guarantee that Spark will compute its underlying data only once across multiple actions. Spark caching and persistence remain explicit user decisions.

Do not introduce threads, multiprocessing or a separate distributed scheduler in the initial release.

⸻

8. Composition Between Pipeline Types

ColumnPipeline and DataFramePipeline must be composable.

column_pipeline = ColumnPipeline([
    speed_ms,
    distance_m,
    distance_km,
])
def enriched_telemetry(
    telemetry: DataFrame,
) -> DataFrame:
    return column_pipeline.transform(
        telemetry,
        outputs=["distance_km"],
    )

The resulting function can be registered as a DataFramePipeline node.

flowchart TD
    A[Raw Telemetry]
    B[DataFramePipeline Node]
    subgraph CP[ColumnPipeline]
        C[speed_ms]
        D[distance_m]
        E[distance_km]
        C --> D --> E
    end
    F[Enriched Telemetry]
    G[Aggregated Summary]
    A --> B
    B --> CP
    CP --> F
    F --> G

No special integration mechanism should be required.

Ordinary Python function composition should remain sufficient.

Nested graph introspection can be introduced later without changing this programming model.

⸻

9. Shared Graph Model

The graph model should be independent of Spark-specific execution logic wherever practical.

Suggested Node structure

from dataclasses import dataclass
from typing import Callable, Tuple
@dataclass(frozen=True)
class Node:
    name: str
    function: Callable
    dependencies: Tuple[str, ...]

The implementation may extend this model with:

* Function module
* Documentation
* Parameter metadata
* Return type metadata
* Node category
* Default parameter information
* Source location

Keep callable objects separate from serializable graph representations.

Graph responsibilities

The common graph layer should support:

* Function registration
* Signature inspection
* Dependency resolution
* Cycle detection
* Topological sorting
* Topological generation grouping
* Upstream traversal
* Downstream traversal
* Subgraph extraction
* External input discovery
* Deterministic serialization

Use graphlib.TopologicalSorter wherever appropriate.

Do not implement a custom topological sorting algorithm without a demonstrated requirement.

Function signature rules

For the initial release:

* Support positional-or-keyword parameters.
* Support keyword-only parameters.
* Reject positional-only parameters.
* Reject *args and **kwargs.
* Reject duplicate node names.
* Use explicitly registered functions only.
* Do not require decorators.
* Do not require type annotations to construct the graph.

ColumnPipeline should initially reject default parameters to keep column dependency resolution unambiguous.

DataFramePipeline may support ordinary Python defaults, provided a registered dependency or explicitly supplied input takes precedence.

Validate that ColumnPipeline functions return PySpark Column objects and DataFramePipeline functions return PySpark DataFrames.

⸻

10. Graph Inspection and Lineage

The dependency graph must be a first-class part of the public API.

Users should be able to inspect a pipeline before executing it.

pipeline.describe()
pipeline.required_inputs(
    outputs=["distance_km"]
)
pipeline.lineage("distance_km")
pipeline.execution_order(
    outputs=["distance_km"]
)
pipeline.to_json()
pipeline.to_mermaid()

Graph inspection must not require:

* A running SparkSession
* A Spark cluster
* Executing registered functions
* Materializing DataFrames

Example JSON representation

{
  "schema_version": "1.0",
  "pipeline_type": "column",
  "nodes": [
    {
      "id": "speed_kmh",
      "kind": "input",
      "dependencies": []
    },
    {
      "id": "speed_ms",
      "kind": "transformation",
      "dependencies": ["speed_kmh"]
    },
    {
      "id": "distance_m",
      "kind": "transformation",
      "dependencies": [
        "speed_ms",
        "duration_s"
      ]
    },
    {
      "id": "duration_s",
      "kind": "input",
      "dependencies": []
    }
  ]
}

The JSON representation should be:

* Versioned
* Deterministic
* Language-independent
* Machine-readable
* Suitable for frontend visualization
* Suitable for AI agent consumption

Lineage in the initial release represents declared function dependencies. It is not a complete analysis of Spark’s internal logical plans or actual source-table lineage.

⸻

11. Visualization and Executable Architecture

The long-term direction is to enable human-AI collaboration through executable semantic graphs.

flowchart LR
    A[Python Source Code]
    B[Semantic Graph]
    C[Graph Visualization]
    D[Human and AI Agent]
    E[Spark Execution]
    A --> B
    B --> C
    B --> E
    C --> D
    D --> A

The graph is not merely documentation describing the pipeline. It is derived from the same dependency model used to execute the pipeline.

This establishes a foundation for:

* Interactive pipeline explorers
* Column dependency inspection
* Impact analysis
* Data lineage visualization
* AI-assisted pipeline development
* Architecture-level reasoning

Initial scope

Provide:

pipeline.to_dict()
pipeline.to_json()
pipeline.to_mermaid()

Mermaid export should return diagram source as a string without requiring a Mermaid installation.

Do not introduce frontend dependencies into the Python package.

A future interactive graph viewer may be implemented as a separate static web application hosted on GitHub Pages, consuming the exported JSON graph.

SVG rendering and visual graph editing are future capabilities, not MVP requirements.

⸻

12. Future Data Quality Integration

The existing pysparky-data-quality project may eventually provide quality validation for pipeline nodes.

Potential future API:

@quality(
    not_null=["vehicle_id"],
    unique=["trip_id"],
)
def cleaned_data(
    raw_data: DataFrame,
) -> DataFrame:
    return raw_data.dropDuplicates()

Alternatively, validation can be composed as an ordinary DataFrame node.

The initial pipeline architecture should not require a dedicated data quality integration.

Data quality operations may trigger Spark actions. Future integrations must make validation and materialization boundaries explicit.

Do not automatically validate every intermediate node.

⸻

13. Error Handling

Provide clear, actionable error messages.

Suggested exception hierarchy:

class PipelineError(Exception):
    pass
class DuplicateNodeError(PipelineError):
    pass
class MissingDependencyError(PipelineError):
    pass
class CircularDependencyError(PipelineError):
    pass
class InvalidSignatureError(PipelineError):
    pass
class InvalidNodeOutputError(PipelineError):
    pass
class UnknownOutputError(PipelineError):
    pass
class ColumnConflictError(PipelineError):
    pass
class NodeExecutionError(PipelineError):
    pass

Example messages:

Circular dependency detected:
speed_ms -> distance_m -> speed_ms
Missing dependency 'duration_s'
required by node 'distance_m'.
Node 'distance_km' returned a float.
Expected a PySpark Column.

Perform structural graph validation during pipeline construction.

Perform runtime input and schema validation before invoking the selected execution subgraph.

Preserve original exceptions using Python exception chaining when adding node-specific context.

⸻

14. Suggested Repository Structure

pysparky-pipeline/
├── .github/
│   └── workflows/
│       ├── package.yml
│       └── release-validation.yml
├── src/
│   └── pysparky_pipeline/
│       ├── __init__.py
│       ├── graph.py
│       ├── node.py
│       ├── resolver.py
│       ├── column.py
│       ├── dataframe.py
│       ├── lineage.py
│       ├── export.py
│       ├── exceptions.py
│       └── py.typed
├── tests/
│   ├── unit/
│   │   ├── test_graph.py
│   │   ├── test_resolver.py
│   │   └── test_export.py
│   └── integration/
│       ├── test_column_pipeline.py
│       ├── test_dataframe_pipeline.py
│       └── test_composition.py
├── examples/
│   ├── column_pipeline.py
│   ├── dataframe_pipeline.py
│   └── composed_pipeline.py
├── docs/
│   ├── architecture.md
│   ├── column_pipeline.md
│   ├── dataframe_pipeline.md
│   └── lineage.md
├── AGENTS.md
├── README.md
├── LICENSE
├── pyproject.toml
└── mise.toml

This structure is illustrative. Consolidate small modules if doing so improves maintainability.

Avoid premature abstraction and excessive file fragmentation.

⸻

15. Development Tooling

Use conventional Python tooling:

* uv for dependency and virtual environment management
* pytest for testing
* Ruff for formatting and linting
* pyproject.toml for project configuration
* mise for pinned development runtimes and tools
* GitHub Actions for continuous integration

End users do not need mise or uv; project dependencies and environments are
managed natively with uv. mise installs pinned development tools.

uv sync --locked
uv run --no-sync pytest
uv run --no-sync ruff check .
uv run --no-sync ruff format --check .
uv build

Do not introduce custom development tooling when standard tools are sufficient.

License original PySparky code and documentation under MIT. Record third-party material and its separate license in THIRD-PARTY-NOTICES.md; do not relicense material without established rights.

⸻

16. Testing Strategy

Graph unit tests

These tests should not require a running SparkSession.

Test:

* Function introspection
* Graph construction
* Topological ordering
* Independent dependency grouping
* Duplicate node detection
* Circular dependency detection
* Unknown output detection
* Missing dependency detection
* Selective subgraph extraction
* Upstream and downstream lineage
* Deterministic graph serialization
* Unsupported function signatures

ColumnPipeline integration tests

Use a local SparkSession.

Test:

* Single derived column
* Multiple independent columns
* Multiple dependency levels
* Functions registered in arbitrary order
* Selective output execution
* Preservation of source columns
* Removal of unrequested intermediate columns
* Missing source columns
* Column name collisions
* Null values
* Native Column expression compatibility
* Incorrect return types
* Reusing a pipeline with different DataFrames

Verify that independent columns are grouped into the same transformation level.

DataFramePipeline integration tests

Test:

* Single DataFrame transformation
* Multiple source DataFrames
* Joins
* Aggregations
* External parameters
* Default parameters
* Shared upstream nodes
* Selective execution
* Incorrect return types
* Node execution failures
* Composition with ColumnPipeline

Verify that unrelated functions are never invoked.

Compatibility tests

Create a CI matrix covering supported combinations of Python, Java and PySpark.

Prioritize Spark 3.3 and 3.5 compatibility before claiming support for additional Spark versions.

Use local-mode Spark for integration testing. No cloud infrastructure should be required.

⸻

17. Performance Requirements

The pipeline framework should introduce minimal driver-side overhead.

Graph construction and dependency resolution should operate in approximately O(V + E) time, where:

* V represents the number of nodes.
* E represents the number of dependency edges.

Deterministic ordering may introduce additional sorting overhead.

Benchmark against equivalent manually written PySpark transformations.

Measure separately:

* Graph construction time
* Dependency resolution time
* Logical plan construction time
* Spark execution time
* Number of generated projection layers
* Behaviour with hundreds of derived columns

Do not claim Spark execution performance improvements without benchmark evidence.

The primary value proposition is maintainability, abstraction, dependency management and lineage, rather than guaranteed computation speed improvements.

⸻

18. Non-Goals

The following are explicitly outside the initial scope:

* Refactoring pysparky-pyspark-helper
* Implementing pysparky-data-quality
* Replacing Apache Hamilton completely
* Supporting Pandas, Polars, Ray or Dask
* Developing another distributed computation engine
* Workflow scheduling
* Cron jobs
* Automatic retries
* Distributed Python function execution
* Automatic Spark caching
* Persistent workflow state
* Automatic checkpointing
* Spark Connect compatibility guarantees
* Kubernetes integration
* Cloud-specific integrations
* SQL parsing
* Web servers
* Interactive graph editors
* Mandatory decorators
* YAML-based pipeline definitions

Resist feature creep.

The initial library should remain small enough for a developer to understand its core implementation without extensive documentation.

⸻

19. Implementation Roadmap

Phase 1 — Shared Graph Engine

Implement:

* Node model
* Function introspection
* Dependency graph
* Validation
* Topological sorting
* Selective dependency resolution
* Unit tests

Phase 2 — ColumnPipeline

Implement:

* Column function registration
* Source column resolution
* Dependency-level transformation grouping
* Selective output generation
* Spark integration tests

Phase 3 — DataFramePipeline

Implement:

* DataFrame function registration
* External input injection
* Selective node execution
* Shared upstream object reuse
* Pipeline composition
* Spark integration tests

Phase 4 — Graph Inspection

Implement:

* Graph description
* Dependency lineage
* Execution plan inspection
* JSON export
* Mermaid export

Phase 5 — Release Engineering

Complete:

* Documentation
* Working examples
* CI compatibility matrix
* Dependency review
* Performance benchmarks
* Package build
* Initial release preparation

Phases 1–5 constitute the initial release scope.

Future releases

Consider:

* Module-based function discovery
* Optional decorators
* Explicit column replacement
* Nested pipeline graph expansion
* Data quality integration
* SVG rendering
* Interactive graph viewer

Evaluate these features individually before adding them.

⸻

20. MVP Acceptance Criteria

The initial release is complete when:

* [ ]	The package can be installed independently.
* [ ]	PySpark is its only direct third-party runtime dependency.
* [ ]	No existing PySparky repository needs to be modified.
* [ ]	Ordinary Python functions can define graph nodes without decorators.
* [ ]	Function registration order does not affect dependency resolution.
* [ ]	ColumnPipeline supports multi-level column dependencies.
* [ ]	Independent columns are grouped by dependency level.
* [ ]	DataFramePipeline supports multiple upstream DataFrames.
* [ ]	DataFramePipeline supports external inputs.
* [ ]	Both pipeline types support selective execution.
* [ ]	Invalid graphs fail with actionable errors.
* [ ]	Native Spark lazy execution is preserved.
* [ ]	Graph inspection does not require a running SparkSession.
* [ ]	Lineage can be inspected programmatically.
* [ ]	JSON and Mermaid exports are available.
* [ ]	Both pipeline types can be composed together.
* [ ]	Compatibility claims are supported by automated tests.
* [ ]	Documentation contains executable examples.
* [ ]	The Python wheel and source distribution build successfully.

⸻

21. Reference Projects

Study these projects for architectural inspiration, not as mandatory dependencies.

* Apache Hamilton — Function-to-DAG programming model.
* Pipefunc — Lightweight function composition and dependency graphs.
* Apache Spark — Native DataFrame and Column APIs.
* Python graphlib — Standard-library dependency resolution.
* PySparky PySpark Helper — Existing ecosystem conventions.
* PySparky Data Quality — Future optional integration.

Do not copy implementations from other projects without reviewing their licences.

⸻

22. Final Engineering Direction

Build a library, not a platform.

Build a dependency abstraction, not a computation engine.

Keep ordinary PySpark functions as the fundamental unit of composition.

The resulting project should enable developers to move from imperative PySpark code towards declarative, inspectable and executable data architectures, while retaining the simplicity and performance characteristics of native Apache Spark.

PySparky Pipeline: Define functions. Declare dependencies. Let Spark execute.
