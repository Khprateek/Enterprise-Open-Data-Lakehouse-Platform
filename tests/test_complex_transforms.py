import os
import shutil
from datetime import date, datetime
from unittest.mock import MagicMock

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, lit

from pyspark_jobs.complex_transforms import normalization
from pyspark_jobs.complex_transforms.marts import inventory_health, sales_summary
from pyspark_jobs.complex_transforms.schemas import (
    DLQ_TABLE_SCHEMA,
    INVENTORY_RAW_SCHEMA,
    INVENTORY_SILVER_SCHEMA,
    SALES_RAW_SCHEMA,
    SALES_SILVER_SCHEMA,
    get_payload_fields,
)
from pyspark_jobs.utils.pyspark_env_config import configure_windows_spark_env
from tests.validate_dataset import run_validation


@pytest.mark.parametrize(
    ("schema", "expected"),
    [
        (
            SALES_RAW_SCHEMA,
            [
                ("event_id", "string"),
                ("timestamp", "double"),
                ("product_id", "string"),
                ("customer_id", "string"),
                ("revenue", "double"),
                ("units_sold", "bigint"),
                ("_corrupt_record", "string"),
            ],
        ),
        (
            INVENTORY_RAW_SCHEMA,
            [
                ("event_id", "string"),
                ("timestamp", "double"),
                ("product_id", "string"),
                ("warehouse_id", "string"),
                ("quantity_change", "bigint"),
                ("event_type", "string"),
                ("_corrupt_record", "string"),
            ],
        ),
    ],
)
def test_raw_schemas(schema, expected):
    assert [(field.name, field.dataType.simpleString()) for field in schema] == expected
    assert all(field.nullable for field in schema)


def test_get_payload_fields_excludes_corrupt_record():
    assert "_corrupt_record" not in [f.name for f in get_payload_fields("sales")]
    assert "_corrupt_record" not in [f.name for f in get_payload_fields("inventory")]
    with pytest.raises(ValueError):
        get_payload_fields("unknown")


@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    if os.getenv("RUN_LOCAL_SPARK_TESTS") != "1":
        pytest.skip("Set RUN_LOCAL_SPARK_TESTS=1 to run local JVM validation tests")
    if not shutil.which("java"):
        pytest.skip("Java is required for local Spark validation tests")
    configure_windows_spark_env(set_python=True)
    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("complex-transform-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .getOrCreate()
    )
    yield spark
    spark.stop()


@pytest.mark.parametrize(
    ("domain", "schema", "payloads", "expected"),
    [
        (
            "sales",
            SALES_RAW_SCHEMA,
            [
                '{"event_id":"e1","timestamp":1.0,"product_id":"p","revenue":5.0,"units_sold":1}',
                "{broken",
                '{"event_id":"e2","timestamp":1.0,"product_id":"p","revenue":-1.0,"units_sold":1}',
                '{"event_id":"e3","timestamp":1.0,"product_id":"p","revenue":1.0,"units_sold":-1}',
            ],
            [None, "MALFORMED_JSON", "INVALID_REVENUE", "INVALID_UNITS_SOLD"],
        ),
        (
            "inventory",
            INVENTORY_RAW_SCHEMA,
            [
                '{"event_id":"e1","timestamp":1.0,"product_id":"p","warehouse_id":"w","quantity_change":-2}',
                '{"event_id":"e2","timestamp":1.0,"product_id":"p","quantity_change":2}',
                '{"event_id":"e3","timestamp":1.0,"product_id":"p","warehouse_id":"w"}',
            ],
            [None, "MISSING_WAREHOUSE_ID", "MISSING_QUANTITY_CHANGE"],
        ),
    ],
)
def test_validation_rules(local_spark, domain, schema, payloads, expected):
    rows = local_spark.createDataFrame(list(enumerate(payloads)), ["id", "payload"])
    parsed = rows.select(
        "id",
        from_json("payload", schema, {"columnNameOfCorruptRecord": "_corrupt_record"}).alias("d"),
    )
    results = (
        parsed.select("id", normalization.validation_error_expr(domain).alias("reason"))
        .orderBy("id")
        .collect()
    )
    assert [row.reason for row in results] == expected


def test_shared_silver_and_dlq_projection(local_spark):
    raw_df = (
        local_spark.createDataFrame(
            [
                (
                    "k1",
                    '{"event_id":"e1","timestamp":1760000000.0,"product_id":"p1","customer_id":"c1","revenue":15.5,"units_sold":2}',
                    "sales_events",
                    0,
                    1,
                ),
                ("k2", "{broken", "sales_events", 0, 2),
            ],
            ["kafka_key", "raw_payload", "topic", "partition", "offset"],
        )
        .withColumn("partition", col("partition").cast("int"))
        .withColumn("kafka_timestamp", lit("2026-10-09 00:00:00").cast("timestamp"))
        .withColumn("ingested_at", lit("2026-10-09 00:00:05").cast("timestamp"))
    )

    classified = normalization.parse_and_classify_raw_df(raw_df, "sales", SALES_RAW_SCHEMA)
    silver_df = normalization.project_silver_output(
        classified.filter(col("error_reason").isNull()), "sales"
    )
    dlq_df = normalization.project_dlq_output(classified.filter(col("error_reason").isNotNull()))

    assert [(f.name, f.dataType.simpleString()) for f in silver_df.schema] == [
        (f.name, f.dataType.simpleString()) for f in SALES_SILVER_SCHEMA
    ]
    assert [(f.name, f.dataType.simpleString()) for f in dlq_df.schema] == [
        (f.name, f.dataType.simpleString()) for f in DLQ_TABLE_SCHEMA
    ]
    assert silver_df.count() == 1
    assert dlq_df.collect()[0]["error_reason"] == "MALFORMED_JSON"

    inv_raw = (
        local_spark.createDataFrame(
            [
                (
                    "i1",
                    '{"event_id":"e1","timestamp":1760000000.0,"product_id":"p1","warehouse_id":"w1","quantity_change":5,"event_type":"RECEIPT"}',
                    "inventory_events",
                    0,
                    1,
                )
            ],
            ["kafka_key", "raw_payload", "topic", "partition", "offset"],
        )
        .withColumn("partition", col("partition").cast("int"))
        .withColumn("kafka_timestamp", lit("2026-10-09 00:00:00").cast("timestamp"))
        .withColumn("ingested_at", lit("2026-10-09 00:00:05").cast("timestamp"))
    )
    inv_classified = normalization.parse_and_classify_raw_df(
        inv_raw, "inventory", INVENTORY_RAW_SCHEMA
    )
    inv_silver = normalization.project_silver_output(
        inv_classified.filter(col("error_reason").isNull()), "inventory"
    )
    assert [(f.name, f.dataType.simpleString()) for f in inv_silver.schema] == [
        (f.name, f.dataType.simpleString()) for f in INVENTORY_SILVER_SCHEMA
    ]


def test_validate_dataset_synthetic(local_spark):
    # Reuse local_spark guard semantics: runs full validation when RUN_LOCAL_SPARK_TESTS=1 + Java
    assert local_spark is not None
    assert run_validation(mode="synthetic") is True


@pytest.mark.parametrize(
    ("module", "runner_name", "pipeline", "domain"),
    [
        (sales_summary, "run_sales_transforms", "fact_sales_summary", "sales"),
        (
            inventory_health,
            "run_inventory_health_transforms",
            "fact_inventory_health",
            "inventory",
        ),
    ],
)
@pytest.mark.parametrize("outcome", ["success", "empty", "merge_failure"])
def test_mart_watermark_flow(monkeypatch, module, runner_name, pipeline, domain, outcome):
    spark = MagicMock()
    incremental = MagicMock()
    incremental.isEmpty.return_value = outcome == "empty"
    processed = datetime(2026, 1, 2, 12)
    incremental.agg.return_value.first.return_value = {"m": processed}
    incremental.select.return_value.distinct.return_value.collect.return_value = [
        {"d": date(2026, 1, 2)}
    ]
    incremental.selectExpr.return_value.first.return_value = {"min_d": date(2026, 1, 2)}
    resolve = MagicMock(return_value=f"nessie.{domain}.structured_events")
    normalize = MagicMock(return_value=(incremental, MagicMock()))
    advance = MagicMock()
    ensure = MagicMock()
    monkeypatch.setattr(module, "resolve_source_table", resolve)
    monkeypatch.setattr(module, "load_normalized_events", normalize)
    monkeypatch.setattr(module, "get_watermark", MagicMock(return_value=None))
    monkeypatch.setattr(module, "advance_watermark", advance)
    monkeypatch.setattr(module, "ensure_marts_namespace_and_watermarks", ensure)
    # Spark column construction requires an active context. These tests cover orchestration.
    for name in ("col", "lit", "spark_max"):
        monkeypatch.setattr(module, name, MagicMock())
    module.col.return_value.__ge__.return_value = MagicMock()
    module.col.return_value.__lt__.return_value = MagicMock()
    if outcome == "merge_failure":

        def execute_sql(statement):
            if "MERGE INTO" in statement:
                raise RuntimeError("merge failed")

        spark.sql.side_effect = execute_sql
        with pytest.raises(RuntimeError, match="merge failed"):
            getattr(module, runner_name)(spark)
    else:
        getattr(module, runner_name)(spark)

    ensure.assert_called_once_with(spark)
    normalize.assert_called_once_with(
        spark, domain, f"nessie.{domain}.structured_events", None, module.LOOKBACK_MINUTES
    )
    if outcome == "success":
        advance.assert_called_once_with(spark, pipeline, processed)
        assert any("MERGE INTO" in call.args[0] for call in spark.sql.call_args_list)
    else:
        advance.assert_not_called()
