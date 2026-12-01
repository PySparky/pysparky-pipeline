import subprocess
import sys


def test_base_import_does_not_import_pyspark() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; from pysparky_pipeline import "
                "ColumnPipeline, DataFramePipeline; "
                "assert ColumnPipeline.__name__ == 'ColumnPipeline'; "
                "assert DataFramePipeline.__name__ == 'DataFramePipeline'; "
                "exec('def source(): return None'); "
                "DataFramePipeline([source]); ColumnPipeline([source]); "
                "dataframe_pipeline = DataFramePipeline([source]); "
                "column_pipeline = ColumnPipeline([source]); "
                "dataframe_pipeline.describe(); dataframe_pipeline.required_inputs(); "
                "dataframe_pipeline.lineage('source'); "
                "dataframe_pipeline.execution_order(); dataframe_pipeline.to_dict(); "
                "dataframe_pipeline.to_json(); dataframe_pipeline.to_mermaid(); "
                "column_pipeline.describe(); column_pipeline.required_inputs(); "
                "column_pipeline.lineage('source'); column_pipeline.execution_order(); "
                "column_pipeline.to_dict(); column_pipeline.to_json(); "
                "column_pipeline.to_mermaid(); "
                "assert 'pyspark' not in sys.modules"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
