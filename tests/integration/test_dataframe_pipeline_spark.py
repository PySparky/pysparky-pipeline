import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from pysparky_pipeline import ColumnPipeline, DataFramePipeline
from pysparky_pipeline.errors import (
    InvalidExecutionInputError,
    InvalidNodeOutputError,
    MissingDependencyError,
    NodeExecutionError,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-dataframe-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_execute_prunes_nodes_and_preserves_requested_output_order(
    spark: SparkSession,
) -> None:
    calls: list[str] = []

    def source(data: DataFrame) -> DataFrame:
        calls.append("source")
        return data

    def selected(source: DataFrame) -> DataFrame:
        calls.append("selected")
        return source.withColumn("selected", F.lit(1))

    def unused(source: DataFrame) -> DataFrame:
        calls.append("unused")
        return source.withColumn("unused", F.lit(1))

    frame = spark.createDataFrame([(1,)], ["id"])
    result = DataFramePipeline([unused, selected, source]).execute(
        outputs=["selected", "source"], inputs={"data": frame}
    )

    assert tuple(result) == ("selected", "source")
    assert calls == ["source", "selected"]
    assert result["selected"].columns == ["id", "selected"]


def test_omitted_outputs_returns_all_nodes_in_graph_order(
    spark: SparkSession,
) -> None:
    def zeta(data: DataFrame) -> DataFrame:
        return data

    def alpha(data: DataFrame) -> DataFrame:
        return data

    frame = spark.createDataFrame([(1,)], ["id"])
    result = DataFramePipeline([zeta, alpha]).execute(inputs={"data": frame})

    assert tuple(result) == ("alpha", "zeta")


def test_multiple_source_dataframes_join_and_aggregate(spark: SparkSession) -> None:
    def orders_df(orders: DataFrame) -> DataFrame:
        return orders

    def customers_df(customers: DataFrame) -> DataFrame:
        return customers

    def joined(orders_df: DataFrame, customers_df: DataFrame) -> DataFrame:
        return orders_df.join(customers_df, on="customer_id")

    def summary(joined: DataFrame) -> DataFrame:
        return joined.groupBy("region").agg(F.sum("amount").alias("total"))

    orders = spark.createDataFrame(
        [(1, 8.0), (1, 5.0), (2, 4.0)], ["customer_id", "amount"]
    )
    customers = spark.createDataFrame(
        [(1, "north"), (2, "south")], ["customer_id", "region"]
    )

    result = DataFramePipeline([summary, joined, customers_df, orders_df]).execute(
        inputs={"orders": orders, "customers": customers}
    )["summary"]

    assert {row["region"]: row["total"] for row in result.collect()} == {
        "north": 13.0,
        "south": 4.0,
    }


def test_shared_upstream_is_called_once_and_object_is_reused(
    spark: SparkSession,
) -> None:
    calls: list[str] = []
    shared_objects: list[DataFrame] = []

    def upstream(data: DataFrame) -> DataFrame:
        calls.append("upstream")
        return data

    def left(upstream: DataFrame) -> DataFrame:
        calls.append("left")
        shared_objects.append(upstream)
        return upstream

    def right(upstream: DataFrame) -> DataFrame:
        calls.append("right")
        shared_objects.append(upstream)
        return upstream

    frame = spark.createDataFrame([(1,)], ["id"])
    result = DataFramePipeline([right, left, upstream]).execute(
        outputs=["right", "left"], inputs={"data": frame}
    )

    assert tuple(result) == ("right", "left")
    assert calls == ["upstream", "left", "right"]
    assert shared_objects[0] is shared_objects[1]


def test_missing_input_is_validated_before_any_node_runs(
    spark: SparkSession,
) -> None:
    calls: list[bool] = []

    def upstream(data: DataFrame) -> DataFrame:
        calls.append(True)
        return data

    def selected(upstream: DataFrame, required_flag: bool) -> DataFrame:
        return upstream.filter(F.lit(required_flag))

    frame = spark.createDataFrame([(1,)], ["id"])
    with pytest.raises(MissingDependencyError, match="required_flag"):
        DataFramePipeline([selected, upstream]).execute(
            outputs=["selected"], inputs={"data": frame}
        )

    assert calls == []


def test_default_and_explicit_external_values_are_supported(
    spark: SparkSession,
) -> None:
    def scaled(data: DataFrame, factor: int = 2) -> DataFrame:
        return data.withColumn("value", F.col("value") * factor)

    frame = spark.createDataFrame([(3,)], ["value"])
    pipeline = DataFramePipeline([scaled])

    default_result = pipeline.execute(inputs={"data": frame})["scaled"]
    supplied_result = pipeline.execute(inputs={"data": frame, "factor": 4})["scaled"]

    assert default_result.collect()[0]["value"] == 6
    assert supplied_result.collect()[0]["value"] == 12


def test_explicit_none_overrides_a_python_default(spark: SparkSession) -> None:
    def scaled(data: DataFrame, factor: int | None = 2) -> DataFrame:
        return data.withColumn(
            "value", F.col("value") * F.lit(0 if factor is None else factor)
        )

    frame = spark.createDataFrame([(3,)], ["value"])
    result = DataFramePipeline([scaled]).execute(
        inputs={"data": frame, "factor": None}
    )["scaled"]

    assert result.collect()[0]["value"] == 0


def test_registered_dependency_takes_precedence_over_its_default(
    spark: SparkSession,
) -> None:
    def source(data: DataFrame) -> DataFrame:
        return data

    def selected(source: DataFrame | None = None) -> DataFrame:
        return source

    frame = spark.createDataFrame([(1,)], ["id"])
    result = DataFramePipeline([selected, source]).execute(inputs={"data": frame})

    assert result["selected"] is result["source"]
    assert result["selected"] is frame


def test_node_name_inputs_are_rejected_before_execution(
    spark: SparkSession,
) -> None:
    calls: list[bool] = []

    def source() -> DataFrame:
        calls.append(True)
        return spark.createDataFrame([(1,)], ["id"])

    with pytest.raises(InvalidExecutionInputError, match="override"):
        DataFramePipeline([source]).execute(inputs={"source": object()})

    assert calls == []


def test_failed_node_has_chained_cause(spark: SparkSession) -> None:
    def failed(data: DataFrame) -> DataFrame:
        raise ValueError("invalid input data")

    frame = spark.createDataFrame([(1,)], ["id"])
    with pytest.raises(NodeExecutionError, match="failed") as raised:
        DataFramePipeline([failed]).execute(inputs={"data": frame})

    assert isinstance(raised.value.__cause__, ValueError)


def test_non_dataframe_return_is_rejected(spark: SparkSession) -> None:
    def invalid(data: DataFrame) -> int:
        return 1

    frame = spark.createDataFrame([(1,)], ["id"])
    with pytest.raises(
        InvalidNodeOutputError, match="expected a pyspark.sql.DataFrame"
    ):
        DataFramePipeline([invalid]).execute(inputs={"data": frame})


def test_dataframe_pipeline_composes_with_column_pipeline(
    spark: SparkSession,
) -> None:
    def source(data: DataFrame) -> DataFrame:
        return data

    def doubled(value: Column) -> Column:
        return value * 2

    columns = ColumnPipeline([doubled])

    def enriched(source: DataFrame) -> DataFrame:
        return columns.transform(source)

    frame = spark.createDataFrame([(5,)], ["value"])
    result = DataFramePipeline([enriched, source]).execute(inputs={"data": frame})[
        "enriched"
    ]

    assert result.collect()[0]["doubled"] == 10


def test_pipeline_can_execute_again_with_new_inputs(spark: SparkSession) -> None:
    def scaled(data: DataFrame) -> DataFrame:
        return data.withColumn("value", F.col("value") * 2)

    pipeline = DataFramePipeline([scaled])
    first = spark.createDataFrame([(2,)], ["value"])
    second = spark.createDataFrame([(7,)], ["value"])

    assert pipeline.execute(inputs={"data": first})["scaled"].collect()[0]["value"] == 4
    assert (
        pipeline.execute(inputs={"data": second})["scaled"].collect()[0]["value"] == 14
    )
