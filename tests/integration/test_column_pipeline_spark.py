import pytest

pytest.importorskip("pyspark")

from pyspark.sql import Column, SparkSession
from pyspark.sql import functions as F

from pysparky_pipeline import ColumnPipeline
from pysparky_pipeline.errors import (
    ColumnConflictError,
    DuplicateOutputError,
    InvalidNodeOutputError,
    MissingDependencyError,
    NodeExecutionError,
    UnknownOutputError,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("pysparky-pipeline-column-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()


def test_transform_prunes_nodes_preserves_sources_and_nulls(
    spark: SparkSession,
) -> None:
    unrelated_calls: list[bool] = []

    def speed_ms(speed_kmh: Column) -> Column:
        return speed_kmh / 3.6

    def distance_m(speed_ms: Column, duration_s: Column) -> Column:
        return speed_ms * duration_s

    def distance_km(distance_m: Column) -> Column:
        return distance_m / 1000

    def unrelated(source: Column) -> Column:
        unrelated_calls.append(True)
        return source + 100

    pipeline = ColumnPipeline([distance_km, unrelated, distance_m, speed_ms])
    dataframe = spark.createDataFrame(
        [(3.6, 1000.0), (None, 2.0)], ["speed_kmh", "duration_s"]
    )

    result = pipeline.transform(dataframe, outputs=["distance_km"])

    assert result.columns == ["speed_kmh", "duration_s", "distance_km"]
    rows = result.collect()
    assert rows[0]["distance_km"] == pytest.approx(1.0)
    assert rows[1]["distance_km"] is None
    assert unrelated_calls == []


def test_transform_groups_independent_nodes_and_keeps_requested_order(
    spark: SparkSession,
) -> None:
    def alpha(source: Column) -> Column:
        return source + 1

    def beta(source: Column) -> Column:
        return source + 2

    def total(alpha: Column, beta: Column) -> Column:
        return alpha + beta

    pipeline = ColumnPipeline([total, beta, alpha])
    dataframe = spark.createDataFrame([(10,)], ["source"])

    result = pipeline.transform(dataframe, outputs=["beta", "alpha"])

    assert pipeline.graph.topological_levels == (("alpha", "beta"), ("total",))
    assert result.columns == ["source", "beta", "alpha"]
    assert result.collect()[0].asDict() == {"source": 10, "beta": 12, "alpha": 11}


def test_transform_without_outputs_generates_all_nodes_in_graph_order(
    spark: SparkSession,
) -> None:
    def zeta(source: Column) -> Column:
        return source + 2

    def alpha(source: Column) -> Column:
        return source + 1

    pipeline = ColumnPipeline([zeta, alpha])
    dataframe = spark.createDataFrame([(1,)], ["source"])

    result = pipeline.transform(dataframe)

    assert result.columns == ["source", "alpha", "zeta"]


def test_empty_output_selection_returns_the_same_dataframe(spark: SparkSession) -> None:
    def derived(source: Column) -> Column:
        return source + 1

    dataframe = spark.createDataFrame([(1,)], ["source"])

    result = ColumnPipeline([derived]).transform(dataframe, outputs=[])

    assert result is dataframe


def test_missing_source_is_reported_before_invoking_functions(
    spark: SparkSession,
) -> None:
    calls: list[bool] = []

    def derived(missing: Column) -> Column:
        calls.append(True)
        return missing + 1

    dataframe = spark.createDataFrame([(1,)], ["present"])
    with pytest.raises(MissingDependencyError, match="missing"):
        ColumnPipeline([derived]).transform(dataframe)

    assert calls == []


def test_output_source_collision_is_reported_before_invoking_functions(
    spark: SparkSession,
) -> None:
    calls: list[bool] = []

    def present(source: Column) -> Column:
        calls.append(True)
        return source + 1

    dataframe = spark.createDataFrame([(1, 2)], ["source", "present"])
    with pytest.raises(ColumnConflictError, match="conflicts with source column"):
        ColumnPipeline([present]).transform(dataframe, outputs=["present"])

    assert calls == []


def test_ambiguous_source_columns_are_rejected(spark: SparkSession) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")

    def derived(value: Column) -> Column:
        return value + 1

    dataframe = session.createDataFrame([(1, 2)], ["value", "VALUE"])
    with pytest.raises(ColumnConflictError, match="ambiguous"):
        ColumnPipeline([derived]).transform(dataframe)


def test_case_sensitive_session_can_preserve_case_distinct_columns(
    spark: SparkSession,
) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "true")

    def derived(source: Column) -> Column:
        return source + 1

    dataframe = session.createDataFrame([(1, 9)], ["source", "SOURCE"])
    result = ColumnPipeline([derived]).transform(dataframe)

    assert result.columns == ["source", "SOURCE", "derived"]
    assert result.collect()[0]["derived"] == 2


def test_case_insensitive_output_collision_is_rejected(spark: SparkSession) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")

    def value(source: Column) -> Column:
        return source + 1

    dataframe = session.createDataFrame([(1, 2)], ["source", "VALUE"])
    with pytest.raises(ColumnConflictError, match="conflicts with source column"):
        ColumnPipeline([value]).transform(dataframe)


def test_case_insensitive_input_reference_matches_one_source_column(
    spark: SparkSession,
) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")

    def derived(value: Column) -> Column:
        return value + 1

    dataframe = session.createDataFrame([(4,)], ["VALUE"])
    result = ColumnPipeline([derived]).transform(dataframe)

    assert result.collect()[0]["derived"] == 5


def test_unicode_output_collision_uses_spark_resolver_before_node_call(
    spark: SparkSession,
) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")
    calls: list[bool] = []

    def i(source: Column) -> Column:
        calls.append(True)
        return source + 1

    dataframe = session.createDataFrame([(7, 3)], ["İ", "source"])
    with pytest.raises(ColumnConflictError, match="conflicts"):
        ColumnPipeline([i]).transform(dataframe)

    assert calls == []


def test_unicode_input_name_must_resolve_in_spark_analyzer(
    spark: SparkSession,
) -> None:
    session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")
    calls: list[bool] = []

    def derived(i: Column) -> Column:
        calls.append(True)
        return i + 1

    dataframe = session.createDataFrame([(7,)], ["İ"])
    with pytest.raises(MissingDependencyError, match="Missing source column 'i'"):
        ColumnPipeline([derived]).transform(dataframe)

    assert calls == []


def test_quoted_top_level_source_names_are_preserved(spark: SparkSession) -> None:
    def derived(source: Column) -> Column:
        return source + 1

    dataframe = spark.createDataFrame([(7, 8, 1)], ["a.b", "a`b", "source"])
    result = ColumnPipeline([derived]).transform(dataframe)

    assert result.columns == ["a.b", "a`b", "source", "derived"]
    assert result.collect()[0]["derived"] == 2


def test_duplicate_and_unknown_outputs_fail_before_node_calls(
    spark: SparkSession,
) -> None:
    calls: list[bool] = []

    def derived(source: Column) -> Column:
        calls.append(True)
        return source + 1

    dataframe = spark.createDataFrame([(1,)], ["source"])
    pipeline = ColumnPipeline([derived])
    with pytest.raises(DuplicateOutputError, match="must be unique"):
        pipeline.transform(dataframe, outputs=["derived", "derived"])
    with pytest.raises(UnknownOutputError, match="missing"):
        pipeline.transform(dataframe, outputs=["missing"])

    assert calls == []


def test_invalid_return_type_raises_typed_error(spark: SparkSession) -> None:
    def invalid(source: Column) -> int:
        return 1

    dataframe = spark.createDataFrame([(1,)], ["source"])
    with pytest.raises(InvalidNodeOutputError, match="expected a PySpark Column"):
        ColumnPipeline([invalid]).transform(dataframe)


def test_node_function_error_is_chained(spark: SparkSession) -> None:
    def invalid(source: Column) -> Column:
        raise ValueError("bad expression")

    dataframe = spark.createDataFrame([(1,)], ["source"])
    with pytest.raises(NodeExecutionError, match="invalid") as raised:
        ColumnPipeline([invalid]).transform(dataframe)

    assert isinstance(raised.value.__cause__, ValueError)


def test_pipeline_can_transform_multiple_dataframes(spark: SparkSession) -> None:
    def doubled(value: Column) -> Column:
        return value * 2

    pipeline = ColumnPipeline([doubled])
    first = spark.createDataFrame([(2,)], ["value"])
    second = spark.createDataFrame([(5,)], ["value"])

    assert pipeline.transform(first).collect()[0]["doubled"] == 4
    assert pipeline.transform(second).collect()[0]["doubled"] == 10


def test_column_pipeline_import_does_not_create_a_spark_session() -> None:
    def source() -> Column:
        return F.lit(1)

    pipeline = ColumnPipeline([source])

    assert pipeline.graph.node_names == ("source",)
