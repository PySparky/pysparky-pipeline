"""Build derived columns from native Spark expressions over synthetic rows."""

from __future__ import annotations

from pyspark.sql import Column, SparkSession

from pysparky_pipeline import ColumnPipeline


def speed_ms(speed_kmh: Column) -> Column:
    return speed_kmh / 3.6


def distance_m(speed_ms: Column, duration_s: Column) -> Column:
    return speed_ms * duration_s


def distance_km(distance_m: Column) -> Column:
    return distance_m / 1000


def main() -> None:
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-column-example")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        telemetry = spark.createDataFrame(
            [(36.0, 120.0), (None, 60.0)], ["speed_kmh", "duration_s"]
        )
        pipeline = ColumnPipeline([distance_km, distance_m, speed_ms])
        result = pipeline.transform(telemetry, outputs=["distance_km"])
        print(result.collect())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
