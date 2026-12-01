"""Join and aggregate two synthetic inputs with DataFramePipeline."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from pysparky_pipeline import DataFramePipeline


def orders(orders_df: DataFrame) -> DataFrame:
    return orders_df


def customers(customers_df: DataFrame) -> DataFrame:
    return customers_df


def joined(orders: DataFrame, customers: DataFrame) -> DataFrame:
    return orders.join(customers, on="customer_id", how="inner")


def regional_sales(joined: DataFrame) -> DataFrame:
    return joined.groupBy("region").agg(F.sum("amount").alias("total_amount"))


def main() -> None:
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-dataframe-example")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        orders_df = spark.createDataFrame(
            [(101, 1, 12.5), (102, 1, 7.5), (103, 2, 9.0)],
            ["order_id", "customer_id", "amount"],
        )
        customers_df = spark.createDataFrame(
            [(1, "north"), (2, "south")], ["customer_id", "region"]
        )
        pipeline = DataFramePipeline([regional_sales, joined, customers, orders])
        result = pipeline.execute(
            outputs=["regional_sales"],
            inputs={"orders_df": orders_df, "customers_df": customers_df},
        )["regional_sales"]
        print(result.collect())
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
