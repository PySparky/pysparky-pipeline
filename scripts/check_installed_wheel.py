"""Exercise the installed wheel with host-provided PySpark."""

from __future__ import annotations

import sys
from pathlib import Path

import pysparky_pipeline
from pysparky_pipeline import ColumnPipeline, DataFramePipeline


def doubled(value: object) -> object:
    return value * 2  # type: ignore[operator]


def orders(orders_df: object) -> object:
    return orders_df


def customers(customers_df: object) -> object:
    return customers_df


def joined(orders: object, customers: object) -> object:
    return orders.join(customers, on="customer_id")  # type: ignore[attr-defined]


def regional_sales(joined: object) -> object:
    from pyspark.sql import functions as F

    return joined.groupBy("region").agg(  # type: ignore[attr-defined]
        F.sum("amount").alias("total_amount")
    )


def main() -> None:
    package_path = Path(pysparky_pipeline.__file__).resolve()
    if "site-packages" not in package_path.parts:
        raise RuntimeError(f"Expected an installed wheel, imported {package_path}")
    if "pyspark" in sys.modules:
        raise RuntimeError("Importing the package unexpectedly imported PySpark")

    column_pipeline = ColumnPipeline([doubled])
    dataframe_pipeline = DataFramePipeline([regional_sales, joined, customers, orders])
    assert column_pipeline.required_inputs() == ("value",)
    assert dataframe_pipeline.required_inputs() == ("customers_df", "orders_df")
    assert column_pipeline.to_dict()["pipeline_type"] == "column"
    assert dataframe_pipeline.to_dict()["pipeline_type"] == "dataframe"
    column_pipeline.to_json()
    dataframe_pipeline.to_mermaid()
    if "pyspark" in sys.modules:
        raise RuntimeError("Inspection unexpectedly imported PySpark")

    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-installed-wheel-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    try:
        values = spark.createDataFrame([(2,), (None,)], ["value"])
        doubled_result = column_pipeline.transform(values)
        assert [row["doubled"] for row in doubled_result.collect()] == [4, None]

        orders_df = spark.createDataFrame(
            [(1, 7.0), (1, 3.0), (2, 4.0)], ["customer_id", "amount"]
        )
        customers_df = spark.createDataFrame(
            [(1, "north"), (2, "south")], ["customer_id", "region"]
        )
        sales = dataframe_pipeline.execute(
            outputs=["regional_sales"],
            inputs={"orders_df": orders_df, "customers_df": customers_df},
        )["regional_sales"]
        totals = {row["region"]: row["total_amount"] for row in sales.collect()}
        assert totals == {"north": 10.0, "south": 4.0}
    finally:
        spark.stop()

    print(
        f"Installed wheel passed import, inspection, and Spark checks: {package_path}"
    )


if __name__ == "__main__":
    main()
