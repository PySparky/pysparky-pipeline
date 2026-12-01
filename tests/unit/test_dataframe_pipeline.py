import pytest

from pysparky_pipeline import DataFramePipeline
from pysparky_pipeline.errors import (
    DuplicateOutputError,
    InvalidExecutionInputError,
    MissingDependencyError,
    UnknownOutputError,
)


def test_construction_records_graph_without_importing_spark() -> None:
    def source(data: object) -> object:
        return data

    pipeline = DataFramePipeline([source])

    assert pipeline.graph.node_names == ("source",)


def test_empty_selection_returns_without_importing_spark() -> None:
    def source(data: object) -> object:
        return data

    assert DataFramePipeline([source]).execute(outputs=[]) == {}


def test_duplicate_and_unknown_outputs_fail_before_importing_spark() -> None:
    calls: list[bool] = []

    def source(data: object) -> object:
        calls.append(True)
        return data

    pipeline = DataFramePipeline([source])

    with pytest.raises(DuplicateOutputError, match="must be unique"):
        pipeline.execute(outputs=["source", "source"])
    with pytest.raises(UnknownOutputError, match="missing"):
        pipeline.execute(outputs=["missing"])

    assert calls == []


def test_invalid_and_missing_inputs_fail_before_importing_spark() -> None:
    calls: list[bool] = []

    def source(data: object, required: object) -> object:
        calls.append(True)
        return data

    pipeline = DataFramePipeline([source])

    with pytest.raises(MissingDependencyError, match="required"):
        pipeline.execute(inputs={"data": object()})
    with pytest.raises(InvalidExecutionInputError, match="Unknown external input"):
        pipeline.execute(inputs={"data": object(), "unrecognized": 1})

    assert calls == []


def test_inputs_cannot_shadow_node_names() -> None:
    def source() -> object:
        return object()

    pipeline = DataFramePipeline([source])

    with pytest.raises(InvalidExecutionInputError, match="override"):
        pipeline.execute(inputs={"source": object()})


def test_non_mapping_inputs_fail_before_importing_spark() -> None:
    def source(value: object) -> object:
        return value

    with pytest.raises(TypeError, match="mapping"):
        DataFramePipeline([source]).execute(inputs=[("value", 1)])  # type: ignore[arg-type]
