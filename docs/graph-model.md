# Shared graph model

`pysparky_pipeline.graph.DependencyGraph` is the Spark-independent graph layer
used by `ColumnPipeline` and `DataFramePipeline`. It establishes dependency
semantics without executing functions or creating Spark objects.

## Registration and parameters

Pass an iterable of explicitly registered ordinary Python functions to
`DependencyGraph`. Each function's `__name__` is its node name and must be a
Python identifier. Names must be unique. The graph does not discover functions,
require decorators, or invoke registered functions.

The graph inspects parameter names. A parameter whose name matches a registered
node is a dependency on that node. Every other parameter is an external input.
Required and defaulted external inputs are recorded separately, and all
defaulted parameter names are retained even when they match registered nodes.
A registered node takes precedence over a parameter's Python default. The
graph does not resolve runtime values or decide whether an external input
exists in a Spark DataFrame; execution APIs validate those values before
running a selected subgraph. `ColumnPipeline` rejects defaults.
`DataFramePipeline` uses defaults for unresolved parameters when no explicit
input is supplied, while registered dependencies take precedence over Python
defaults.

Positional-or-keyword and keyword-only parameters are supported. Positional-only
parameters, `*args`, and `**kwargs` are rejected when the graph is constructed.
Type annotations are optional and do not affect dependency resolution.

## Ordering and selection

The graph uses Python's standard-library
[`graphlib.TopologicalSorter`](https://docs.python.org/3/library/graphlib.html).
Each topological level contains the nodes that become ready together. Names
within a level are sorted so results do not depend on function registration
order.

`upstream(name)` returns registered transitive dependencies, excluding `name`,
in topological order. `downstream(name)` returns registered transitive
dependents in topological order, also excluding `name`. `prune(outputs)` returns
the requested nodes and their transitive registered dependencies. Unrelated
nodes are excluded; an unknown output raises `UnknownOutputError`.

These operations inspect metadata only. They do not call user functions, import
PySpark, construct a `SparkSession`, or trigger Spark actions. The graph's node
metadata and returned graph collections are immutable.

Both pipeline APIs expose this metadata through `execution_order`,
`required_inputs`, and `lineage`. Their `describe`, `to_dict`, `to_json`, and
`to_mermaid` methods use the same graph contract without evaluating a node.
See [`inspection.md`](inspection.md) for return shapes and the versioned export
schema.

## Errors

Graph construction raises `DuplicateNodeError` for duplicate names,
`InvalidSignatureError` for unsupported names or signatures, and
`CircularDependencyError` for cycles. Traversal of an unknown node raises
`UnknownNodeError`. Selecting an unknown output raises `UnknownOutputError`.

The graph is the shared foundation for the two pipeline APIs; it is not a task
scheduler or a standalone Spark execution engine.
