"""Local PySpark JVM tests for YAML contract DLQ routing, PII tokenization parity, SCD2 hashing, and WAP audits."""

from __future__ import annotations

import json
import os
import shutil

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit

from jobs.silver.build_scd2_products import extract_latest_ndc_changes
from jobs.silver.refine_disruptions import project_silver_disruptions
from lakehouse.catalog.contracts import load_schema_contract
from lakehouse.catalog.nessie_wap import WapAuditError
from lakehouse.config import configure_windows_spark_env
from lakehouse.governance.tokenization import deterministic_token
from lakehouse.quality.dlq_router import parse_and_validate_json, project_dlq_records
from lakehouse.quality.wap_auditor import evaluate_table_expectations


@pytest.fixture(scope="module")
def local_spark(tmp_path_factory):
    if os.getenv("RUN_LOCAL_SPARK_TESTS") != "1":
        pytest.skip("Set RUN_LOCAL_SPARK_TESTS=1 to run local Spark JVM tests")
    if not shutil.which("java"):
        pytest.skip("Java is required for local Spark tests")

    configure_windows_spark_env(set_python=True)
    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    spark = (
        SparkSession.builder.master("local[1]")
        .appName("pharma-lakehouse-spark-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", str(warehouse))
        .getOrCreate()
    )
    yield spark
    spark.stop()


def test_disruption_contract_dlq_and_pii_tokenization_parity(local_spark):
    contract = load_schema_contract("drug_disruptions")
    salt = "unit-test-salt"

    rows = [
        (
            "k1",
            json.dumps(
                {
                    "event_id": "recall_001",
                    "source_type": "RECALL",
                    "product_ndc": "0069-3060-75",
                    "generic_name": "AZITHROMYCIN",
                    "recall_number": "D-001-2026",
                    "status": "Ongoing",
                    "classification": "Class I",
                    "recalling_firm": "Acme Pharma",
                    "firm_address": "100 Main St",
                    "firm_city": "Newark",
                    "firm_state": "NJ",
                    "firm_country": "US",
                    "reason_for_disruption": "Contamination",
                    "event_date": "2026-04-01",
                    "report_date": "2026-04-02",
                }
            ),
            "events.drug_disruptions",
            0,
            1,
        ),
        ("k2", "{broken_json", "events.drug_disruptions", 0, 2),
        (
            "k3",
            json.dumps(
                {
                    "event_id": "bad_enum",
                    "source_type": "UNKNOWN",
                    "status": "Ongoing",
                    "recalling_firm": "Acme",
                    "event_date": "2026-04-01",
                }
            ),
            "events.drug_disruptions",
            0,
            3,
        ),
        (
            "k4",
            json.dumps(
                {
                    "event_id": "bad_date",
                    "source_type": "RECALL",
                    "status": "Ongoing",
                    "recalling_firm": "Acme",
                    "event_date": "not-a-date",
                }
            ),
            "events.drug_disruptions",
            0,
            4,
        ),
    ]
    raw_df = (
        local_spark.createDataFrame(rows, ["kafka_key", "raw_payload", "topic", "partition", "offset"])
        .withColumn("partition", col("partition").cast("int"))
        .withColumn("kafka_timestamp", lit("2026-04-02 10:00:00").cast("timestamp"))
        .withColumn("ingested_at", lit("2026-04-02 10:00:05").cast("timestamp"))
    )

    classified = parse_and_validate_json(raw_df, contract)
    valid_df = classified.filter(col("error_reason").isNull())
    dlq_df = project_dlq_records(classified.filter(col("error_reason").isNotNull()), contract)

    dlq_reasons = {r["error_reason"] for r in dlq_df.select("error_reason").collect()}
    assert dlq_reasons == {"MALFORMED_JSON", "INVALID_ENUM_SOURCE_TYPE", "INVALID_DATE_EVENT_DATE"}

    silver = project_silver_disruptions(valid_df, pii_salt=salt).collect()
    assert len(silver) == 1
    assert silver[0]["firm_address_token"] == deterministic_token("100 Main St", salt)


def test_ndc_change_extraction_and_scd2_hashing(local_spark):
    contract = load_schema_contract("ndc_products")

    ev_v1 = json.dumps(
        {
            "product_ndc": "0069-3060",
            "generic_name": "AZITHROMYCIN",
            "brand_name": "ZITHROMAX",
            "labeler_name": "Pfizer",
            "finished": True,
            "change_op": "UPSERT",
            "event_ts": "2026-04-02T10:00:00+00:00",
        }
    )
    ev_v2 = json.dumps(
        {
            "product_ndc": "0069-3060",
            "generic_name": "AZITHROMYCIN",
            "brand_name": "ZITHROMAX",
            "labeler_name": "Pfizer Global",
            "finished": True,
            "change_op": "UPSERT",
            "event_ts": "2026-04-02T10:05:00+00:00",
        }
    )
    raw_ndc = (
        local_spark.createDataFrame(
            [("0069-3060", ev_v1, 1), ("0069-3060", ev_v2, 2)],
            ["kafka_key", "raw_payload", "offset"],
        )
        .withColumn("ingested_at", lit("2026-04-02 10:00:00").cast("timestamp"))
    )

    latest = extract_latest_ndc_changes(raw_ndc, contract.scd2_tracked_columns).collect()
    assert len(latest) == 1
    assert latest[0]["labeler_name"] == "Pfizer Global"
    assert latest[0]["record_hash"] is not None


def test_wap_auditor_pass_and_fail_enforcement(local_spark):
    good_df = local_spark.createDataFrame(
        [("e1", "RECALL", "Acme"), ("e2", "SHORTAGE", "Baxter")],
        ["event_id", "source_type", "recalling_firm"],
    )
    good_df.createOrReplaceTempView("vw_good_disruptions")

    rules = {
        "min_rows": 1,
        "not_null": ["event_id", "recalling_firm"],
        "unique": ["event_id"],
        "allowed_values": {"source_type": ["SHORTAGE", "RECALL"]},
    }
    results = evaluate_table_expectations(local_spark, "vw_good_disruptions", rules)
    assert all(r.passed for r in results)

    bad_df = local_spark.createDataFrame(
        [("e1", "RECALL", "Acme"), ("e1", "BAD_ENUM", None)],
        ["event_id", "source_type", "recalling_firm"],
    )
    bad_df.createOrReplaceTempView("vw_bad_disruptions")
    bad_results = evaluate_table_expectations(local_spark, "vw_bad_disruptions", rules)
    failed_checks = {r.check_name for r in bad_results if not r.passed}
    assert "not_null:recalling_firm" in failed_checks
    assert "unique:event_id" in failed_checks
    assert "allowed_values:source_type" in failed_checks
    assert WapAuditError is not None
