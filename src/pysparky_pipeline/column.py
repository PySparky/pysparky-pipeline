"""Native PySpark column pipeline construction and lazy transformation."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from pysparky_pipeline.errors import (
    ColumnConflictError,
    InvalidNodeOutputError,
    InvalidSignatureError,
    MissingDependencyError,
    NodeExecutionError,
)
from pysparky_pipeline.graph import DependencyGraph

if TYPE_CHECKING:
    from pyspark.sql import DataFrame  # type: ignore[import-not-found]


def _spark_api() -> tuple[type[Any], type[Any], Any]:
    try:
        from pyspark.sql import Column, DataFrame, functions  # type: ignore[import-not-found]
    except ImportError as error:
        raise ImportError(
            "ColumnPipeline.transform requires PySpark; install the optional "
            "'spark' extra or provide PySpark in the host runtime."
        ) from error
    return Column, DataFrame, functions


def _resolver_key(name: str, *, case_sensitive: bool) -> str:
    return name if case_sensitive else name.casefold()


def _quoted_column(name: str, functions: Any) -> Any:
    escaped_name = name.replace("`", "``")
    return functions.col(f"`{escaped_name}`")


class ColumnPipeline:
    """Build lazy DataFrame projections from functions returning Columns.

    Function names define output columns, and parameter names define source or
    derived-column dependencies. The pipeline stores graph metadata only; a
    Spark transformation is constructed when :meth:`transform` is called.
    """

    def __init__(self, functions: Iterable[Callable[..., object]]) -> None:
        self._graph = DependencyGraph(functions)
        for node in self._graph.nodes:
            if node.defaulted_parameters:
                names = ", ".join(repr(name) for name in node.defaulted_parameters)
                raise InvalidSignatureError(
                    f"ColumnPipeline does not support default parameters on node "
                    f"'{node.name}': {names}."
                )

    @property
    def graph(self) -> DependencyGraph:
        """Return the immutable dependency graph used by this pipeline."""
        return self._graph

    def transform(
        self,
        dataframe: DataFrame,
        outputs: Iterable[str] | None = None,
    ) -> DataFrame:
        """Return a lazy DataFrame with the selected derived columns appended."""
        column_type, dataframe_type, functions = _spark_api()
        if not isinstance(dataframe, dataframe_type):
            raise TypeError("dataframe must be a pyspark.sql.DataFrame")

        output_names = self._requested_outputs(outputs)
        if not output_names:
            return dataframe

        selected_graph = self._graph.prune(output_names)
        source_columns = tuple(dataframe.columns)
        case_sensitive = (
            dataframe.sparkSession.conf.get("spark.sql.caseSensitive").lower() == "true"
        )
        self._validate_columns(
            selected_graph,
            source_columns,
            case_sensitive=case_sensitive,
        )

        result = dataframe
        for level in selected_graph.topological_levels:
            expressions: dict[str, Any] = {}
            for node_name in level:
                node = selected_graph.get_node(node_name)
                arguments = {
                    parameter: _quoted_column(parameter, functions)
                    for parameter in node.parameters
                }
                try:
                    expression = node.function(**arguments)
                except Exception as error:
                    raise NodeExecutionError(
                        f"Node '{node.name}' failed while building a Column expression."
                    ) from error

                if not isinstance(expression, column_type):
                    actual_type = type(expression).__name__
                    raise InvalidNodeOutputError(
                        f"Node '{node.name}' returned {actual_type}; "
                        "expected a PySpark Column."
                    )
                expressions[node.name] = expression

            result = result.withColumns(expressions)

        selected_columns = [_quoted_column(name, functions) for name in source_columns]
        selected_columns.extend(
            _quoted_column(name, functions) for name in output_names
        )
        return result.select(*selected_columns)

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
            raise ColumnConflictError("requested output names must be unique")
        return output_names

    def _validate_columns(
        self,
        graph: DependencyGraph,
        source_columns: tuple[str, ...],
        *,
        case_sensitive: bool,
    ) -> None:
        source_by_key: dict[str, str] = {}
        for source_name in source_columns:
            key = _resolver_key(source_name, case_sensitive=case_sensitive)
            existing = source_by_key.get(key)
            if existing is not None:
                raise ColumnConflictError(
                    f"Source columns '{existing}' and '{source_name}' are "
                    "ambiguous under Spark's column resolver."
                )
            source_by_key[key] = source_name

        derived_by_key: dict[str, str] = {}
        for node_name in graph.node_names:
            key = _resolver_key(node_name, case_sensitive=case_sensitive)
            existing_derived = derived_by_key.get(key)
            if existing_derived is not None:
                raise ColumnConflictError(
                    f"Derived columns '{existing_derived}' and '{node_name}' "
                    "conflict under Spark's column resolver."
                )
            derived_by_key[key] = node_name
            existing_source = source_by_key.get(key)
            if existing_source is not None:
                raise ColumnConflictError(
                    f"Derived column '{node_name}' conflicts with source column "
                    f"'{existing_source}'."
                )

        for input_name in graph.required_external_inputs:
            key = _resolver_key(input_name, case_sensitive=case_sensitive)
            derived_name = derived_by_key.get(key)
            if derived_name is not None:
                raise ColumnConflictError(
                    f"External input '{input_name}' is ambiguous with derived "
                    f"column '{derived_name}'."
                )
            if key not in source_by_key:
                requiring_nodes = tuple(
                    node.name
                    for node in graph.nodes
                    if input_name in node.required_inputs
                )
                nodes = ", ".join(repr(name) for name in requiring_nodes)
                raise MissingDependencyError(
                    f"Missing source column '{input_name}' required by node(s) {nodes}."
                )
