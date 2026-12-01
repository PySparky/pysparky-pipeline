import subprocess
import sys


def test_base_import_does_not_import_pyspark() -> None:
    subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; from pysparky_pipeline import ColumnPipeline; "
                "assert ColumnPipeline.__name__ == 'ColumnPipeline'; "
                "assert 'pyspark' not in sys.modules"
            ),
        ],
        check=True,
        capture_output=True,
        text=True,
    )
