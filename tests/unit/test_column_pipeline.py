import pytest

from pysparky_pipeline import ColumnPipeline
from pysparky_pipeline.errors import InvalidSignatureError


def test_column_pipeline_exports_graph_without_importing_spark() -> None:
    def source() -> int:
        return 1

    pipeline = ColumnPipeline([source])

    assert pipeline.graph.node_names == ("source",)


def test_column_pipeline_rejects_defaulted_parameters() -> None:
    def source(value: int = 1) -> int:
        return value

    with pytest.raises(InvalidSignatureError, match="default parameters"):
        ColumnPipeline([source])


def test_column_pipeline_rejects_defaults_on_registered_dependencies() -> None:
    def source() -> int:
        return 1

    def derived(source: int = 2) -> int:
        return source

    with pytest.raises(InvalidSignatureError, match="default parameters"):
        ColumnPipeline([source, derived])
