import json

import pytest

from pysparky_pipeline import ColumnPipeline, DataFramePipeline
from pysparky_pipeline.errors import DuplicateOutputError, UnknownOutputError


def test_column_pipeline_inspection_is_metadata_only(
    capsys: pytest.CaptureFixture[str],
) -> None:
    calls: list[bool] = []

    def source(raw: object) -> object:
        calls.append(True)
        return raw

    def middle(source: object, extra: object) -> object:
        calls.append(True)
        return source

    def result(middle: object) -> object:
        calls.append(True)
        return middle

    pipeline = ColumnPipeline([result, middle, source])

    assert pipeline.execution_order(outputs=["result"]) == (
        "source",
        "middle",
        "result",
    )
    assert pipeline.required_inputs(outputs=["result"]) == ("extra", "raw")
    assert pipeline.lineage("result") == {
        "node": "result",
        "dependencies": ("middle",),
        "external_inputs": (),
        "upstream_nodes": ("source", "middle"),
        "required_inputs": ("extra", "raw"),
        "optional_inputs": (),
    }
    assert "ColumnPipeline" in pipeline.describe()
    assert pipeline.to_dict()["pipeline_type"] == "column"
    assert pipeline.to_json() == pipeline.to_json()
    assert "flowchart TD" in pipeline.to_mermaid()
    assert calls == []
    assert capsys.readouterr().out == ""


def test_dataframe_pipeline_reports_required_and_optional_lineage() -> None:
    def source(raw: object) -> object:
        return raw

    def middle(source: object, multiplier: int = 2) -> object:
        return source

    def result(middle: object, region: str) -> object:
        return middle

    pipeline = DataFramePipeline([result, middle, source])

    assert pipeline.required_inputs() == ("raw", "region")
    assert pipeline.required_inputs(outputs=["middle"]) == ("raw",)
    assert "DataFramePipeline" in pipeline.describe()
    assert pipeline.lineage("result") == {
        "node": "result",
        "dependencies": ("middle",),
        "external_inputs": ("region",),
        "upstream_nodes": ("source", "middle"),
        "required_inputs": ("raw", "region"),
        "optional_inputs": ("multiplier",),
    }


def test_graph_json_is_versioned_deterministic_and_registration_independent() -> None:
    def source(raw: object) -> object:
        return raw

    def result(source: object, scale: int) -> object:
        return source

    first = DataFramePipeline([result, source])
    second = DataFramePipeline([source, result])

    expected = {
        "schema_version": "1.0",
        "pipeline_type": "dataframe",
        "nodes": [
            {
                "id": "raw",
                "kind": "input",
                "dependencies": [],
                "required": True,
            },
            {
                "id": "scale",
                "kind": "input",
                "dependencies": [],
                "required": True,
            },
            {
                "id": "source",
                "kind": "transformation",
                "dependencies": ["raw"],
            },
            {
                "id": "result",
                "kind": "transformation",
                "dependencies": ["scale", "source"],
            },
        ],
    }
    assert first.to_dict() == expected
    assert second.to_dict() == expected
    assert first.to_json() == second.to_json()
    assert json.loads(first.to_json()) == expected


def test_mermaid_uses_stable_safe_ids_and_declared_edges() -> None:
    def source(raw: object) -> object:
        return raw

    def result(source: object, scale: object) -> object:
        return source

    first = DataFramePipeline([source, result])
    second = DataFramePipeline([result, source])
    diagram = first.to_mermaid()

    assert diagram == second.to_mermaid()
    assert 'node_0["input: raw"]' in diagram
    assert 'node_1["input: scale"]' in diagram
    assert 'node_2["transformation: source"]' in diagram
    assert 'node_3["transformation: result"]' in diagram
    assert "node_0 --> node_2" in diagram
    assert "node_1 --> node_3" in diagram
    assert "node_2 --> node_3" in diagram


def test_composed_pipeline_inspection_keeps_graph_boundaries() -> None:
    calls: list[bool] = []

    def doubled(value: object) -> object:
        calls.append(True)
        return value

    columns = ColumnPipeline([doubled])

    def source(data: object) -> object:
        return data

    def enriched(source: object) -> object:
        return columns.transform(source)

    pipeline = DataFramePipeline([enriched, source])
    export = pipeline.to_dict()

    assert export["nodes"] == [
        {
            "id": "data",
            "kind": "input",
            "dependencies": [],
            "required": True,
        },
        {
            "id": "source",
            "kind": "transformation",
            "dependencies": ["data"],
        },
        {
            "id": "enriched",
            "kind": "transformation",
            "dependencies": ["source"],
        },
    ]
    assert calls == []


def test_inspection_reuses_output_validation() -> None:
    def source(raw: object) -> object:
        return raw

    pipeline = DataFramePipeline([source])

    with pytest.raises(DuplicateOutputError, match="must be unique"):
        pipeline.execution_order(outputs=["source", "source"])
    with pytest.raises(UnknownOutputError, match="missing"):
        pipeline.required_inputs(outputs=["missing"])
