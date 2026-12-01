"""Spark-independent inspection and serialization for pipeline graphs."""

from __future__ import annotations

import json
from collections.abc import Iterable
from typing import Literal

from pysparky_pipeline.errors import DuplicateOutputError
from pysparky_pipeline.graph import DependencyGraph

PipelineType = Literal["column", "dataframe"]


def _requested_outputs(
    graph: DependencyGraph, outputs: Iterable[str] | None
) -> tuple[str, ...]:
    if outputs is None:
        return graph.topological_order
    if isinstance(outputs, (str, bytes)):
        raise TypeError("outputs must be an iterable of node names, not a string")
    try:
        output_names = tuple(outputs)
    except TypeError as error:
        raise TypeError("outputs must be an iterable of node names") from error
    if any(not isinstance(name, str) for name in output_names):
        raise TypeError("output names must be strings")
    if len(set(output_names)) != len(output_names):
        raise DuplicateOutputError("requested output names must be unique")
    return output_names


def _selected_graph(
    graph: DependencyGraph, outputs: Iterable[str] | None
) -> DependencyGraph:
    return graph.prune(_requested_outputs(graph, outputs))


class _PipelineInspection:
    """Shared metadata-only inspection API for pipeline implementations."""

    _graph: DependencyGraph
    _pipeline_type: PipelineType

    def describe(self) -> str:
        """Return a concise, deterministic summary without printing it."""
        order = self._graph.topological_order
        required = self._graph.required_external_inputs
        optional = self._graph.optional_external_inputs
        pipeline_name = (
            "ColumnPipeline" if self._pipeline_type == "column" else "DataFramePipeline"
        )
        lines = [
            pipeline_name,
            f"  Nodes: {len(order)}",
            f"  Execution order: {_display_names(order)}",
            f"  Required inputs: {_display_names(required)}",
            f"  Optional inputs: {_display_names(optional)}",
        ]
        return "\n".join(lines)

    def required_inputs(self, outputs: Iterable[str] | None = None) -> tuple[str, ...]:
        """Return required external inputs for all or selected output nodes."""
        return _selected_graph(self._graph, outputs).required_external_inputs

    def lineage(self, name: str) -> dict[str, object]:
        """Describe declared upstream nodes and inputs for one output node."""
        node = self._graph.get_node(name)
        selected = self._graph.prune((name,))
        return {
            "node": node.name,
            "dependencies": node.dependencies,
            "external_inputs": node.external_inputs,
            "upstream_nodes": self._graph.upstream(name),
            "required_inputs": selected.required_external_inputs,
            "optional_inputs": selected.optional_external_inputs,
        }

    def execution_order(self, outputs: Iterable[str] | None = None) -> tuple[str, ...]:
        """Return the deterministic order for the selected dependency closure."""
        return _selected_graph(self._graph, outputs).topological_order

    def to_dict(self) -> dict[str, object]:
        """Return the versioned, language-independent graph representation."""
        required_inputs = frozenset(self._graph.required_external_inputs)
        input_nodes: list[dict[str, object]] = [
            {
                "id": name,
                "kind": "input",
                "dependencies": [],
                "required": name in required_inputs,
            }
            for name in self._graph.external_inputs
        ]
        transformation_nodes: list[dict[str, object]] = []
        for name in self._graph.topological_order:
            node = self._graph.get_node(name)
            dependencies = sorted((*node.dependencies, *node.external_inputs))
            transformation_nodes.append(
                {
                    "id": name,
                    "kind": "transformation",
                    "dependencies": dependencies,
                }
            )
        return {
            "schema_version": "1.0",
            "pipeline_type": self._pipeline_type,
            "nodes": [*input_nodes, *transformation_nodes],
        }

    def to_json(self) -> str:
        """Serialize :meth:`to_dict` using stable standard-library JSON."""
        return json.dumps(self.to_dict(), ensure_ascii=False, sort_keys=True, indent=2)

    def to_mermaid(self) -> str:
        """Return deterministic Mermaid flowchart source for declared edges."""
        nodes = [
            *((name, "input") for name in self._graph.external_inputs),
            *((name, "transformation") for name in self._graph.topological_order),
        ]
        identifiers = {name: f"node_{index}" for index, (name, _) in enumerate(nodes)}
        lines = ["flowchart TD"]
        for name, kind in nodes:
            identifier = identifiers[name]
            label = json.dumps(f"{kind}: {name}", ensure_ascii=False)
            lines.append(f"    {identifier}[{label}]")

        for name in self._graph.topological_order:
            node = self._graph.get_node(name)
            dependencies = sorted((*node.dependencies, *node.external_inputs))
            for dependency in dependencies:
                lines.append(f"    {identifiers[dependency]} --> {identifiers[name]}")
        return "\n".join(lines)


def _display_names(names: tuple[str, ...]) -> str:
    return ", ".join(names) if names else "(none)"
