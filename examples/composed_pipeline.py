"""Compose column transformations inside a DataFrame-level pipeline node."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pysparky_pipeline import ColumnPipeline, DataFramePipeline


def amount_with_tax(amount: Column, tax_rate: float) -> Column:
    return amount * (1 + tax_rate)


column_pipeline = ColumnPipeline([amount_with_tax])


def orders(orders_df: DataFrame) -> DataFrame:
    return orders_df


def enriched(orders: DataFrame, tax_rate: float) -> DataFrame:
    orders_with_rate = orders.withColumn("tax_rate", F.lit(tax_rate))
    return column_pipeline.transform(
        orders_with_rate,
        outputs=["amount_with_tax"],
    )


def daily_totals(enriched: DataFrame) -> DataFrame:
    return enriched.groupBy("order_date").agg(
        F.sum("amount_with_tax").alias("daily_total")
    )


def main() -> None:
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-composition-example")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        orders_df = spark.createDataFrame(
            [("2026-01-01", 10.0), ("2026-01-01", 5.0), ("2026-01-02", 8.0)],
            ["order_date", "amount"],
        )
        pipeline = DataFramePipeline([daily_totals, enriched, orders])
        result = pipeline.execute(
            outputs=["daily_totals"],
            inputs={"orders_df": orders_df, "tax_rate": 0.1},
        )["daily_totals"]
        print(result.collect())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
