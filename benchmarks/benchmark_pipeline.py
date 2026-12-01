"""Measure ColumnPipeline graph, planning, and Spark action overhead."""

from __future__ import annotations

import argparse
import json
import operator
import platform
import subprocess
from collections.abc import Callable
from datetime import datetime, timezone
from functools import reduce
from statistics import median
from time import perf_counter
from typing import Any

import pyspark
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pysparky_pipeline import ColumnPipeline


def _make_increment(name: str) -> Callable[[Column], Column]:
    def increment(source: Column) -> Column:
        return source + 1.0

    increment.__name__ = name
    return increment


def _measure(
    function: Callable[[], object], *, warmups: int, iterations: int
) -> dict[str, object]:
    for _ in range(warmups):
        function()
    samples_ms = []
    for _ in range(iterations):
        start = perf_counter()
        function()
        samples_ms.append((perf_counter() - start) * 1000)
    return {"median_ms": median(samples_ms), "samples_ms": samples_ms}


def _java_version() -> str:
    result = subprocess.run(
        ["java", "-version"], capture_output=True, check=True, text=True
    )
    version_lines = (result.stderr or result.stdout).splitlines()
    return version_lines[0].strip() if version_lines else "unknown"


def _native_projection(
    dataframe: DataFrame, output_names: tuple[str, ...]
) -> DataFrame:
    expressions: dict[str, Column] = {
        name: F.col("source") + 1.0 for name in output_names
    }
    return dataframe.withColumns(expressions)


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=10_000)
    parser.add_argument("--columns", type=int, default=200)
    parser.add_argument("--warmups", type=int, default=1)
    parser.add_argument("--iterations", type=int, default=5)
    args = parser.parse_args()
    if args.rows < 1 or args.columns < 1 or args.warmups < 0 or args.iterations < 1:
        parser.error(
            "rows/columns/iterations must be positive and warmups non-negative"
        )
    return args


def main() -> None:
    args = _parse_args()
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-benchmark")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        dataframe = spark.range(args.rows).select(
            F.col("id").cast("double").alias("source")
        )
        functions = tuple(
            _make_increment(f"derived_{index:03d}") for index in range(args.columns)
        )
        output_names = tuple(function.__name__ for function in functions)
        pipeline = ColumnPipeline(functions)

        pipeline_plan = pipeline.transform(dataframe, outputs=output_names)
        native_plan = _native_projection(dataframe, output_names)
        sum_expression = reduce(
            operator.add,
            (F.col(name) for name in output_names),
            F.lit(0.0),
        )
        pipeline_action = pipeline_plan.agg(F.sum(sum_expression).alias("total"))
        native_action = native_plan.agg(F.sum(sum_expression).alias("total"))
        pipeline_total = pipeline_action.collect()[0]["total"]
        native_total = native_action.collect()[0]["total"]
        if pipeline_total != native_total:
            raise RuntimeError(
                f"Pipeline/native results differ: {pipeline_total} != {native_total}"
            )

        def build_pipeline() -> DataFrame:
            return pipeline.transform(dataframe, outputs=output_names)

        def build_native() -> DataFrame:
            return _native_projection(dataframe, output_names)

        def build_graph() -> ColumnPipeline:
            return ColumnPipeline(functions)

        pipeline_metrics: dict[str, Any] = {
            "graph_construction": _measure(
                build_graph, warmups=args.warmups, iterations=args.iterations
            ),
            "dependency_resolution": _measure(
                lambda: pipeline.graph.prune(output_names),
                warmups=args.warmups,
                iterations=args.iterations,
            ),
            "plan_construction": _measure(
                build_pipeline, warmups=args.warmups, iterations=args.iterations
            ),
            "spark_action": _measure(
                pipeline_action.collect,
                warmups=args.warmups,
                iterations=args.iterations,
            ),
            "withColumns_projection_levels": len(pipeline.graph.topological_levels),
        }
        native_metrics = {
            "plan_construction": _measure(
                build_native, warmups=args.warmups, iterations=args.iterations
            ),
            "spark_action": _measure(
                native_action.collect,
                warmups=args.warmups,
                iterations=args.iterations,
            ),
            "withColumns_projection_calls": 1,
        }

        report = {
            "benchmark": "column_pipeline_vs_native_projection",
            "measured_at_utc": datetime.now(timezone.utc).isoformat(),
            "environment": {
                "platform": platform.platform(),
                "python": platform.python_version(),
                "pyspark": pyspark.__version__,
                "spark": spark.version,
                "java": _java_version(),
                "master": spark.sparkContext.master,
            },
            "parameters": {
                "rows": args.rows,
                "derived_columns": args.columns,
                "warmups": args.warmups,
                "iterations": args.iterations,
            },
            "pipeline": pipeline_metrics,
            "native": native_metrics,
            "result_total": pipeline_total,
        }
        print(json.dumps(report, ensure_ascii=False, indent=2, sort_keys=True))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
