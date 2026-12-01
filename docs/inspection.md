# Graph inspection and exports

`ColumnPipeline` and `DataFramePipeline` expose the same metadata-only
inspection methods. They use registered function signatures and the shared
dependency graph; they do not import PySpark, create a session, call a function,
or materialize a DataFrame.

## Selection and lineage

- `execution_order(outputs=None)` returns all node names in deterministic
  topological order. With selected outputs, it returns only their transitive
  registered dependencies and the requested nodes, in execution order.
- `required_inputs(outputs=None)` returns a sorted tuple of required external
  parameter names for all nodes or the selected dependency closure. Optional
  `DataFramePipeline` parameters are omitted unless another selected node
  requires that input name. `ColumnPipeline` parameters are required inputs.
- `lineage(name)` returns a dictionary containing the node name, its direct
  registered dependencies, its direct external inputs, transitive registered
  upstream nodes, and the required and optional external inputs for that
  output's closure.
- `describe()` returns concise, deterministic text; it does not print.

For example, a `report` node depending on `joined` might return:

```python
{
    "node": "report",
    "dependencies": ("joined",),
    "external_inputs": (),
    "upstream_nodes": ("customers", "orders", "joined"),
    "required_inputs": ("customers_df", "orders_df"),
    "optional_inputs": (),
}
```

This lineage describes declared function dependencies and external parameters.
It does not inspect Spark logical plans, determine the tables read by user
functions, or infer physical data lineage.

## Versioned JSON

`to_dict()` returns schema version `1.0`. The top-level keys are
`schema_version`, `pipeline_type` (`column` or `dataframe`), and `nodes`.
External parameters are listed as input nodes, sorted by name. Each input node
has `id`, `kind: "input"`, an empty `dependencies` list, and a `required`
boolean. Registered functions follow in deterministic topological order. Each
function node has `id`, `kind: "transformation"`, and a sorted `dependencies`
list containing its direct registered dependencies and external parameters.

```json
{
  "schema_version": "1.0",
  "pipeline_type": "dataframe",
  "nodes": [
    {
      "dependencies": [],
      "id": "orders_df",
      "kind": "input",
      "required": true
    },
    {
      "dependencies": ["orders_df"],
      "id": "orders",
      "kind": "transformation"
    }
  ]
}
```

`to_json()` serializes this representation with sorted object keys, stable node
ordering, UTF-8 characters, and standard-library JSON. It is safe to compare
or consume across processes with the same schema version. The schema does not
serialize Python callables, annotations, or default values.

## Mermaid

`to_mermaid()` returns Mermaid flowchart source. It assigns safe generated node
IDs in the same order as the JSON export and emits edges for declared function
parameters. The method does not require a Mermaid package, renderer, or web
service. The graph can be embedded in Markdown or passed to another tool for
rendering.

## Composition boundary

Inspection of a `DataFramePipeline` node describes its declared parameters.
If that function calls `ColumnPipeline.transform`, the nested column graph is
not implicitly expanded into the DataFrame graph. Inspect the `ColumnPipeline`
directly when its internal column dependencies are needed.
