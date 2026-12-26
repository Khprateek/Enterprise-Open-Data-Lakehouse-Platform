"""Automated Lakehouse schema contract, synthetic pipeline, and live audit validator."""

import argparse
import os
import shutil
import sys
import tempfile
from pathlib import Path

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.sql import SparkSession, Window  # noqa: E402
from pyspark.sql.functions import avg, col, count, lit, row_number  # noqa: E402
from pyspark.sql.functions import round as _round  # noqa: E402
from pyspark.sql.functions import sum as _sum  # noqa: E402

from pyspark_jobs.complex_transforms.normalization import (  # noqa: E402
    parse_and_classify_raw_df,
    project_dlq_output,
    project_silver_output,
)
from pyspark_jobs.complex_transforms.schemas import (  # noqa: E402
    BRONZE_TABLE_SCHEMA,
    DLQ_TABLE_SCHEMA,
    FACT_INVENTORY_HEALTH_SCHEMA,
    FACT_SALES_SUMMARY_SCHEMA,
    INVENTORY_RAW_SCHEMA,
    INVENTORY_SILVER_SCHEMA,
    SALES_RAW_SCHEMA,
    SALES_SILVER_SCHEMA,
    get_payload_fields,
)
from pyspark_jobs.utils.pyspark_env_config import (  # noqa: E402
    configure_windows_spark_env,
    get_lakehouse_config,
    load_project_env,
)

EXPECTED_RAW_SALES_FIELDS = [
    ("event_id", "string"),
    ("timestamp", "double"),
    ("product_id", "string"),
    ("customer_id", "string"),
    ("revenue", "double"),
    ("units_sold", "bigint"),
    ("_corrupt_record", "string"),
]

EXPECTED_RAW_INVENTORY_FIELDS = [
    ("event_id", "string"),
    ("timestamp", "double"),
    ("product_id", "string"),
    ("warehouse_id", "string"),
    ("quantity_change", "bigint"),
    ("event_type", "string"),
    ("_corrupt_record", "string"),
]

EXPECTED_TABLE_CONTRACTS = {
    "sales.raw_events": BRONZE_TABLE_SCHEMA,
    "inventory.raw_events": BRONZE_TABLE_SCHEMA,
    "sales.dlq_events": DLQ_TABLE_SCHEMA,
    "inventory.dlq_events": DLQ_TABLE_SCHEMA,
    "sales.structured_events": SALES_SILVER_SCHEMA,
    "inventory.structured_events": INVENTORY_SILVER_SCHEMA,
    "marts.fact_sales_summary": FACT_SALES_SUMMARY_SCHEMA,
    "marts.fact_inventory_health": FACT_INVENTORY_HEALTH_SCHEMA,
}

VALID_STOCKOUT_STATUSES = {"CRITICAL_STOCKOUT", "LOW_STOCK_WARNING", "OPTIMAL"}


def _schema_signature(schema) -> list[tuple[str, str]]:
    return [(field.name, field.dataType.simpleString()) for field in schema]


def _build_local_spark(warehouse_dir: str) -> SparkSession:
    configure_windows_spark_env(set_python=True)
    return (
        SparkSession.builder.master("local[1]")
        .appName("lakehouse-dataset-validation")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", warehouse_dir)
        .getOrCreate()
    )


def _validate_contract_definitions(assert_check) -> None:
    assert_check(
        "Raw Schema Contract: SALES_RAW_SCHEMA",
        _schema_signature(SALES_RAW_SCHEMA) == EXPECTED_RAW_SALES_FIELDS,
        f"Fields: {_schema_signature(SALES_RAW_SCHEMA)}",
    )
    assert_check(
        "Raw Schema Contract: INVENTORY_RAW_SCHEMA",
        _schema_signature(INVENTORY_RAW_SCHEMA) == EXPECTED_RAW_INVENTORY_FIELDS,
        f"Fields: {_schema_signature(INVENTORY_RAW_SCHEMA)}",
    )
    assert_check(
        "Payload Field Helper Excludes _corrupt_record (sales)",
        [f.name for f in get_payload_fields("sales")]
        == ["event_id", "timestamp", "product_id", "customer_id", "revenue", "units_sold"],
        "Verified clean Silver column projection",
    )
    assert_check(
        "Payload Field Helper Excludes _corrupt_record (inventory)",
        [f.name for f in get_payload_fields("inventory")]
        == ["event_id", "timestamp", "product_id", "warehouse_id", "quantity_change", "event_type"],
        "Verified clean Silver column projection",
    )

    for table_name, schema in EXPECTED_TABLE_CONTRACTS.items():
        assert_check(
            f"Iceberg Table Contract Defined: {table_name}",
            len(schema.fields) > 0 and all(f.name for f in schema.fields),
            f"{len(schema.fields)} typed columns",
        )


def _validate_synthetic_spark(assert_check) -> None:
    has_java = shutil.which("java") is not None
    require_spark = os.getenv("RUN_LOCAL_SPARK_TESTS") == "1"
    if not has_java:
        if require_spark:
            assert_check(
                "Local Spark Availability",
                False,
                "RUN_LOCAL_SPARK_TESTS=1 requires Java in PATH",
            )
            return
        print("  [INFO] Java not found in PATH; skipping JVM DataFrame execution checks.")
        return

    with tempfile.TemporaryDirectory() as tmp_dir:
        existing_spark = SparkSession.getActiveSession()
        owns_spark = existing_spark is None
        spark = existing_spark or _build_local_spark(tmp_dir)
        try:
            sales_rows = [
                (
                    "k1",
                    '{"event_id":"s-1","timestamp":1760000000.0,"product_id":"PRD-100","customer_id":"CUST-1","revenue":120.50,"units_sold":2}',
                    "sales_events",
                    0,
                    1,
                ),
                (
                    "k1",
                    '{"event_id":"s-1","timestamp":1760000005.0,"product_id":"PRD-100","customer_id":"CUST-1","revenue":125.00,"units_sold":2}',
                    "sales_events",
                    0,
                    2,
                ),
                (
                    "k2",
                    '{"event_id":"s-2","timestamp":1760000010.0,"product_id":"PRD-200","customer_id":"CUST-2","revenue":50.00,"units_sold":1}',
                    "sales_events",
                    0,
                    3,
                ),
                ("k3", "{broken_json", "sales_events", 0, 4),
                (
                    "k4",
                    '{"event_id":"s-bad-ts","product_id":"PRD-200","customer_id":"CUST-2","revenue":50.00,"units_sold":1}',
                    "sales_events",
                    0,
                    5,
                ),
                (
                    "k5",
                    '{"event_id":"s-bad-rev","timestamp":1760000010.0,"product_id":"PRD-200","revenue":-5.0,"units_sold":1}',
                    "sales_events",
                    0,
                    6,
                ),
                (
                    "k6",
                    '{"event_id":"s-bad-units","timestamp":1760000010.0,"product_id":"PRD-200","revenue":10.0,"units_sold":-1}',
                    "sales_events",
                    0,
                    7,
                ),
            ]
            sales_bronze = (
                spark.createDataFrame(
                    sales_rows, ["kafka_key", "raw_payload", "topic", "partition", "offset"]
                )
                .withColumn("partition", col("partition").cast("int"))
                .withColumn("kafka_timestamp", lit("2026-10-09 00:00:00").cast("timestamp"))
                .withColumn("ingested_at", lit("2026-10-09 00:00:05").cast("timestamp"))
            )
            assert_check(
                "Bronze Sales Matches Contract",
                _schema_signature(sales_bronze.schema) == _schema_signature(BRONZE_TABLE_SCHEMA),
                "Columns and types match BRONZE_TABLE_SCHEMA",
            )

            sales_classified = parse_and_classify_raw_df(sales_bronze, "sales", SALES_RAW_SCHEMA)
            sales_silver_raw = project_silver_output(
                sales_classified.filter(col("error_reason").isNull()), "sales"
            )
            sales_dlq = project_dlq_output(
                sales_classified.filter(col("error_reason").isNotNull())
            )

            assert_check(
                "Silver Sales Matches Contract",
                _schema_signature(sales_silver_raw.schema)
                == _schema_signature(SALES_SILVER_SCHEMA),
                "Columns and types match SALES_SILVER_SCHEMA",
            )
            assert_check(
                "DLQ Sales Matches Contract",
                _schema_signature(sales_dlq.schema) == _schema_signature(DLQ_TABLE_SCHEMA),
                "Columns and types match DLQ_TABLE_SCHEMA",
            )

            dlq_reasons = {r["error_reason"] for r in sales_dlq.select("error_reason").collect()}
            assert_check(
                "DLQ Captures All Sales Poison Pills",
                dlq_reasons
                == {"MALFORMED_JSON", "MISSING_TIMESTAMP", "INVALID_REVENUE", "INVALID_UNITS_SOLD"},
                f"Observed DLQ reasons: {sorted(dlq_reasons)}",
            )

            dedup_w = Window.partitionBy("event_id").orderBy(col("timestamp").desc())
            sales_dedup = (
                sales_silver_raw.withColumn("_rn", row_number().over(dedup_w))
                .filter(col("_rn") == 1)
                .drop("_rn")
            )
            assert_check(
                "Silver Sales Deduplicates event_id",
                sales_dedup.count() == 2
                and sales_dedup.select("event_id").distinct().count() == 2,
                f"Deduped row count={sales_dedup.count()}",
            )

            gold_sales = sales_dedup.groupBy(
                col("timestamp").cast("date").alias("event_date"), col("product_id")
            ).agg(
                _round(_sum("revenue"), 2).alias("total_revenue"),
                _sum("units_sold").alias("total_units_sold"),
                count("event_id").alias("transaction_count"),
                _round(avg(col("revenue") / col("units_sold")), 2).alias("avg_order_value"),
            )
            assert_check(
                "Gold fact_sales_summary Matches Contract",
                _schema_signature(gold_sales.schema)
                == _schema_signature(FACT_SALES_SUMMARY_SCHEMA),
                f"Schema: {_schema_signature(gold_sales.schema)}",
            )
            bad_gold_sales = gold_sales.filter(
                (col("total_revenue") < 0)
                | (col("total_units_sold") < 0)
                | (col("transaction_count") <= 0)
            ).count()
            assert_check(
                "Gold fact_sales_summary Business Invariants",
                bad_gold_sales == 0 and gold_sales.count() == 2,
                f"Rows={gold_sales.count()}, violations={bad_gold_sales}",
            )

            inv_rows = [
                (
                    "i1",
                    '{"event_id":"inv-1","timestamp":1760000000.0,"product_id":"PRD-100","warehouse_id":"WH-1","quantity_change":80,"event_type":"RECEIPT"}',
                    "inventory_events",
                    0,
                    1,
                ),
                (
                    "i2",
                    '{"event_id":"inv-2","timestamp":1760000005.0,"product_id":"PRD-100","warehouse_id":"WH-1","quantity_change":-20,"event_type":"PICK"}',
                    "inventory_events",
                    0,
                    2,
                ),
                (
                    "i3",
                    '{"event_id":"inv-bad-wh","timestamp":1760000010.0,"product_id":"PRD-100","quantity_change":5,"event_type":"RECEIPT"}',
                    "inventory_events",
                    0,
                    3,
                ),
                (
                    "i4",
                    '{"event_id":"inv-bad-qty","timestamp":1760000010.0,"product_id":"PRD-100","warehouse_id":"WH-1","event_type":"PICK"}',
                    "inventory_events",
                    0,
                    4,
                ),
            ]
            inv_bronze = (
                spark.createDataFrame(
                    inv_rows, ["kafka_key", "raw_payload", "topic", "partition", "offset"]
                )
                .withColumn("partition", col("partition").cast("int"))
                .withColumn("kafka_timestamp", lit("2026-10-09 00:00:00").cast("timestamp"))
                .withColumn("ingested_at", lit("2026-10-09 00:00:05").cast("timestamp"))
            )
            inv_classified = parse_and_classify_raw_df(inv_bronze, "inventory", INVENTORY_RAW_SCHEMA)
            inv_silver = project_silver_output(
                inv_classified.filter(col("error_reason").isNull()), "inventory"
            )
            inv_dlq = project_dlq_output(inv_classified.filter(col("error_reason").isNotNull()))

            assert_check(
                "Silver Inventory Matches Contract",
                _schema_signature(inv_silver.schema) == _schema_signature(INVENTORY_SILVER_SCHEMA),
                "Columns and types match INVENTORY_SILVER_SCHEMA",
            )
            inv_dlq_reasons = {r["error_reason"] for r in inv_dlq.select("error_reason").collect()}
            assert_check(
                "DLQ Captures All Inventory Poison Pills",
                inv_dlq_reasons == {"MISSING_WAREHOUSE_ID", "MISSING_QUANTITY_CHANGE"},
                f"Observed DLQ reasons: {sorted(inv_dlq_reasons)}",
            )
        finally:
            if owns_spark:
                spark.stop()


def _validate_parquet_dir(data_dir: str, assert_check) -> None:
    if not os.path.exists(data_dir):
        assert_check("Target Parquet Directory Exists", False, f"Directory '{data_dir}' not found")
        return

    loaded: dict[str, pd.DataFrame] = {}
    for entry in os.listdir(data_dir):
        item_path = os.path.join(data_dir, entry)
        name = entry[:-8] if entry.endswith(".parquet") else entry
        try:
            loaded[name] = pd.read_parquet(item_path)
        except Exception:
            continue

    assert_check(
        "Loaded Exported Parquet Tables",
        len(loaded) > 0,
        f"Loaded {len(loaded)} table(s) from {data_dir}",
    )

    for expected_key, schema in EXPECTED_TABLE_CONTRACTS.items():
        alt_key = expected_key.replace(".", "_")
        df = loaded.get(expected_key) if expected_key in loaded else loaded.get(alt_key)
        if df is None:
            continue
        expected_cols = [f.name for f in schema.fields]
        missing = [c for c in expected_cols if c not in df.columns]
        assert_check(
            f"Parquet Contract {expected_key}",
            not missing,
            "All expected columns present" if not missing else f"Missing columns: {missing}",
        )


def _validate_live_trino(assert_check) -> None:
    import trino

    cfg = get_lakehouse_config()
    conn = trino.dbapi.connect(
        host=cfg.trino_host,
        port=cfg.trino_port,
        user=cfg.trino_user,
        catalog=cfg.trino_catalog,
        http_scheme="http",
    )
    cur = conn.cursor()
    try:
        for table_name, schema in EXPECTED_TABLE_CONTRACTS.items():
            schema_name, rel_name = table_name.split(".")
            cur.execute(f"DESCRIBE {cfg.trino_catalog}.{schema_name}.{rel_name}")
            actual_cols = [row[0] for row in cur.fetchall()]
            expected_cols = [f.name for f in schema.fields]
            assert_check(
                f"Trino Schema Contract {table_name}",
                actual_cols == expected_cols,
                f"Columns match ({len(actual_cols)})"
                if actual_cols == expected_cols
                else f"Expected {expected_cols}, got {actual_cols}",
            )

        cur.execute(
            "SELECT COUNT(*) FROM iceberg.sales.structured_events "
            "WHERE event_id IS NULL OR product_id IS NULL OR timestamp IS NULL OR revenue < 0 OR units_sold < 0"
        )
        bad_silver_sales = int(cur.fetchone()[0] or 0)
        assert_check(
            "Live Silver Sales Integrity",
            bad_silver_sales == 0,
            f"{bad_silver_sales} invalid Silver sales rows",
        )

        cur.execute(
            "SELECT COUNT(*) FROM iceberg.marts.fact_inventory_health "
            "WHERE stockout_risk_status NOT IN ('CRITICAL_STOCKOUT', 'LOW_STOCK_WARNING', 'OPTIMAL')"
        )
        bad_status = int(cur.fetchone()[0] or 0)
        assert_check(
            "Live Gold Inventory Status Enum",
            bad_status == 0,
            f"{bad_status} unexpected stockout_risk_status rows",
        )
    finally:
        cur.close()
        conn.close()


def run_validation(mode: str = "synthetic", data_dir: str | None = None) -> bool:
    print("=" * 80)
    print("LAKEHOUSE SCHEMA & DATA QUALITY VALIDATION SUITE")
    print(f"Mode: {mode}" + (f" | Target Directory: {data_dir}" if data_dir else ""))
    print("=" * 80)

    results: list[dict[str, str]] = []

    def assert_check(test_name: str, passed: bool, details: str = "") -> None:
        status = "PASSED" if passed else "FAILED"
        print(f"[{status}] {test_name}: {details}")
        results.append({"Test": test_name, "Status": status, "Details": details})

    _validate_contract_definitions(assert_check)

    if mode == "synthetic":
        _validate_synthetic_spark(assert_check)
    elif mode == "parquet":
        if not data_dir:
            assert_check("Parquet Target Specified", False, "--data-dir is required for parquet mode")
        else:
            _validate_parquet_dir(data_dir, assert_check)
    elif mode == "trino":
        _validate_live_trino(assert_check)
    else:
        assert_check("Validation Mode", False, f"Unknown mode: {mode}")

    print("=" * 80)
    failed_count = sum(1 for r in results if r["Status"] == "FAILED")
    passed_count = sum(1 for r in results if r["Status"] == "PASSED")
    print(f"VALIDATION SUMMARY: {passed_count} PASSED | {failed_count} FAILED")
    print("=" * 80)
    return passed_count > 0 and failed_count == 0


def main() -> int:
    load_project_env()
    parser = argparse.ArgumentParser(description="Validate Lakehouse schemas and data quality")
    parser.add_argument(
        "--mode",
        choices=["synthetic", "parquet", "trino"],
        default=None,
        help="Validation mode: synthetic (default), parquet (local dir), or trino (live cluster)",
    )
    parser.add_argument(
        "--data-dir",
        default=None,
        help="Directory of exported Lakehouse Parquet tables when using parquet mode",
    )
    args = parser.parse_args()

    mode = args.mode or ("parquet" if args.data_dir else "synthetic")
    success = run_validation(mode=mode, data_dir=args.data_dir)
    return 0 if success else 1


if __name__ == "__main__":
    sys.exit(main())
