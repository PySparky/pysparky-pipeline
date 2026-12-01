"""Native PySpark column pipeline construction and lazy transformation."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from typing import TYPE_CHECKING, Any

from pysparky_pipeline.errors import (
    ColumnConflictError,
    DuplicateOutputError,
    InvalidNodeOutputError,
    InvalidSignatureError,
    MissingDependencyError,
    NodeExecutionError,
)
from pysparky_pipeline.graph import DependencyGraph
from pysparky_pipeline.inspection import _PipelineInspection

if TYPE_CHECKING:
    from pyspark.sql import DataFrame  # type: ignore[import-not-found]


def _spark_api() -> tuple[type[Any], type[Any], Any, Any]:
    try:
        from pyspark.errors import AnalysisException  # type: ignore[import-not-found]
        from pyspark.sql import Column, DataFrame, functions  # type: ignore[import-not-found]
    except ImportError as error:
        raise ImportError(
            "ColumnPipeline.transform requires PySpark; install the optional "
            "'spark' extra or provide PySpark in the host runtime."
        ) from error
    return Column, DataFrame, functions, AnalysisException


def _quoted_column(name: str, functions: Any) -> Any:
    escaped_name = name.replace("`", "``")
    return functions.col(f"`{escaped_name}`")


class ColumnPipeline(_PipelineInspection):
    """Build lazy DataFrame projections from functions returning Columns.

    Function names define output columns, and parameter names define source or
    derived-column dependencies. The pipeline stores graph metadata only; a
    Spark transformation is constructed when :meth:`transform` is called.
    """

    _pipeline_type = "column"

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
        column_type, dataframe_type, functions, analysis_exception = _spark_api()
        if not isinstance(dataframe, dataframe_type):
            raise TypeError("dataframe must be a pyspark.sql.DataFrame")

        output_names = self._requested_outputs(outputs)
        if not output_names:
            return dataframe

        selected_graph = self._graph.prune(output_names)
        source_columns = tuple(dataframe.columns)
        self._validate_columns(
            selected_graph,
            dataframe,
            source_columns,
            functions=functions,
            analysis_exception=analysis_exception,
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
            raise DuplicateOutputError("requested output names must be unique")
        return output_names

    def _validate_columns(
        self,
        graph: DependencyGraph,
        dataframe: DataFrame,
        source_columns: tuple[str, ...],
        *,
        functions: Any,
        analysis_exception: Any,
    ) -> None:
        if source_columns:
            try:
                source_schema = dataframe.select(
                    *(_quoted_column(name, functions) for name in source_columns)
                ).schema
                if len(source_schema.fields) != len(source_columns):
                    raise ColumnConflictError(
                        "Source columns could not be resolved unambiguously."
                    )
            except analysis_exception as error:
                raise ColumnConflictError(
                    "Source columns are ambiguous under Spark's column resolver."
                ) from error

        node_names = graph.node_names
        if node_names:
            try:
                projected = dataframe.withColumns(
                    {name: functions.lit(None) for name in node_names}
                )
                projected_column_count = len(projected.columns)
            except analysis_exception as error:
                raise ColumnConflictError(
                    "Derived columns conflict under Spark's column resolver."
                ) from error
            expected_column_count = len(source_columns) + len(node_names)
            if projected_column_count != expected_column_count:
                raise ColumnConflictError(
                    "A derived column conflicts with source column(s) or another "
                    "derived column under Spark's column resolver."
                )

        for input_name in graph.required_external_inputs:
            try:
                input_schema = dataframe.select(
                    _quoted_column(input_name, functions)
                ).schema
                if len(input_schema.fields) != 1:
                    raise MissingDependencyError(
                        f"Missing source column '{input_name}'."
                    )
            except analysis_exception as error:
                error_class = error.getErrorClass()
                if error_class is None or not error_class.startswith(
                    "UNRESOLVED_COLUMN"
                ):
                    raise
                requiring_nodes = tuple(
                    node.name
                    for node in graph.nodes
                    if input_name in node.required_inputs
                )
                nodes = ", ".join(repr(name) for name in requiring_nodes)
                raise MissingDependencyError(
                    f"Missing source column '{input_name}' required by node(s) {nodes}."
                ) from error
