"""Driver-side execution of graph functions that return native DataFrames."""

from __future__ import annotations

from collections.abc import Callable, Iterable, Mapping
from typing import TYPE_CHECKING, Any

from pysparky_pipeline.errors import (
    DuplicateOutputError,
    InvalidExecutionInputError,
    InvalidNodeOutputError,
    MissingDependencyError,
    NodeExecutionError,
)
from pysparky_pipeline.graph import DependencyGraph
from pysparky_pipeline.inspection import _PipelineInspection

if TYPE_CHECKING:
    from pyspark.sql import DataFrame  # type: ignore[import-not-found]


def _dataframe_type() -> type[Any]:
    try:
        from pyspark.sql import DataFrame  # type: ignore[import-not-found]
    except ImportError as error:
        raise ImportError(
            "DataFramePipeline.execute requires PySpark; install the optional "
            "'spark' extra or provide PySpark in the host runtime."
        ) from error
    return DataFrame


class DataFramePipeline(_PipelineInspection):
    """Execute selected graph functions that return PySpark DataFrames.

    Registered functions are called on the driver in deterministic
    topological order. The pipeline itself does not schedule Spark jobs,
    create sessions, perform actions, or cache intermediate DataFrames.
    """

    _pipeline_type = "dataframe"

    def __init__(self, functions: Iterable[Callable[..., object]]) -> None:
        self._graph = DependencyGraph(functions)

    @property
    def graph(self) -> DependencyGraph:
        """Return the immutable dependency graph used by this pipeline."""
        return self._graph

    def execute(
        self,
        outputs: Iterable[str] | None = None,
        inputs: Mapping[str, object] | None = None,
    ) -> dict[str, DataFrame]:
        """Execute the requested outputs and return their DataFrames by name.

        If ``outputs`` is omitted, all nodes are returned in deterministic
        topological order. An explicit selection runs only those nodes and
        their registered dependencies, returning the requested nodes in the
        order supplied. ``inputs`` supplies values for unresolved function
        parameters; Python defaults apply when no value is supplied.
        """
        output_names = self._requested_outputs(outputs)
        input_values = self._validated_inputs(inputs)

        selected_graph = self._graph.prune(output_names)
        missing = tuple(
            name
            for name in selected_graph.required_external_inputs
            if name not in input_values
        )
        if missing:
            details = []
            for input_name in missing:
                requiring_nodes = tuple(
                    node.name
                    for node in selected_graph.nodes
                    if input_name in node.required_inputs
                )
                nodes = ", ".join(repr(name) for name in requiring_nodes)
                details.append(f"{input_name!r} (required by {nodes})")
            raise MissingDependencyError(
                "Missing required external input(s): " + "; ".join(details) + "."
            )

        if not output_names:
            return {}

        dataframe_type = _dataframe_type()
        results: dict[str, DataFrame] = {}
        for node_name in selected_graph.topological_order:
            node = selected_graph.get_node(node_name)
            arguments: dict[str, object] = {}
            for parameter in node.parameters:
                if parameter in node.dependencies:
                    arguments[parameter] = results[parameter]
                elif parameter in input_values:
                    arguments[parameter] = input_values[parameter]
                elif parameter not in node.defaulted_parameters:
                    # Required inputs were checked before any node was called.
                    raise MissingDependencyError(
                        f"Missing required external input {parameter!r} for "
                        f"node {node.name!r}."
                    )

            try:
                result = node.function(**arguments)
            except Exception as error:
                raise NodeExecutionError(
                    f"Node {node.name!r} failed during DataFrame execution."
                ) from error

            if not isinstance(result, dataframe_type):
                actual_type = type(result).__name__
                raise InvalidNodeOutputError(
                    f"Node {node.name!r} returned {actual_type}; "
                    "expected a pyspark.sql.DataFrame."
                )
            results[node_name] = result

        return {name: results[name] for name in output_names}

    def _requested_outputs(self, outputs: Iterable[str] | None) -> tuple[str, ...]:
        if outputs is None:
            return self._graph.topological_order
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

    def _validated_inputs(
        self, inputs: Mapping[str, object] | None
    ) -> dict[str, object]:
        if inputs is None:
            return {}
        if not isinstance(inputs, Mapping):
            raise TypeError("inputs must be a mapping from names to values")
        try:
            input_values = dict(inputs.items())
        except (TypeError, ValueError) as error:
            raise InvalidExecutionInputError(
                "inputs must be a stable mapping from names to values"
            ) from error

        invalid_names = tuple(
            name for name in input_values if not isinstance(name, str)
        )
        if invalid_names:
            raise InvalidExecutionInputError(
                "input names must be strings; received "
                + ", ".join(repr(name) for name in invalid_names)
                + "."
            )

        node_name_overrides = tuple(
            name for name in input_values if name in self._graph.node_names
        )
        if node_name_overrides:
            raise InvalidExecutionInputError(
                "inputs cannot override registered node name(s): "
                + ", ".join(repr(name) for name in node_name_overrides)
                + "."
            )

        unknown_names = tuple(
            name for name in input_values if name not in self._graph.external_inputs
        )
        if unknown_names:
            raise InvalidExecutionInputError(
                "Unknown external input name(s): "
                + ", ".join(repr(name) for name in unknown_names)
                + "."
            )
        return input_values
