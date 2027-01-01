"""Local PySpark JVM tests for YAML contract DLQ routing, PII tokenization parity, SCD2 hashing, and WAP audits."""

from __future__ import annotations

import json
import os
import shutil

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, expr, lit

from jobs.silver.build_rxnorm_map import project_silver_rxnorm
from jobs.silver.build_scd2_pricing import extract_nadac_scd2_versions
from jobs.silver.build_scd2_products import extract_latest_ndc_changes
from jobs.silver.refine_disruptions import project_silver_disruptions
from jobs.silver.refine_faers_safety import project_silver_faers
from lakehouse.catalog.contracts import load_schema_contract
from lakehouse.catalog.nessie_wap import WapAuditError
from lakehouse.config import configure_windows_spark_env
from lakehouse.governance.tokenization import deterministic_token
from lakehouse.quality.dlq_router import parse_and_validate_json, project_dlq_records
from lakehouse.quality.wap_auditor import evaluate_table_expectations
from lakehouse.transforms.ndc import (
    ndc_to_hipaa_11_col,
    ndc_to_hipaa_11_sql,
    ndc_to_product_9_col,
    ndc_to_product_9_sql,
    normalize_ndc_9,
    normalize_ndc_11,
)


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


def test_faers_contract_dlq_and_pii_tokenization(local_spark):
    contract = load_schema_contract("faers_safety")
    salt = "faers-test-salt"
    rows = [
        (
            "0069-3060",
            json.dumps(
                {
                    "safetyreportid": "90001",
                    "receivedate": "20260401",
                    "serious": "1",
                    "seriousness_death": "0",
                    "seriousness_hospitalization": "1",
                    "occur_country": "US",
                    "reporter_country": "US",
                    "patient_sex": "2",
                    "patient_onset_age": "54",
                    "product_ndcs": ["0069-3060"],
                    "medicinal_products": ["AZITHROMYCIN"],
                    "reactions": ["Nausea", "Rash"],
                }
            ),
            "events.faers_safety",
            0,
            1,
        ),
        (
            "0069-3060",
            json.dumps(
                {
                    "safetyreportid": "90001",
                    "receivedate": "20260402",
                    "serious": "1",
                    "seriousness_death": "1",
                    "seriousness_hospitalization": "1",
                    "occur_country": "US",
                    "patient_onset_age": "54",
                    "product_ndcs": ["0069-3060"],
                    "medicinal_products": ["AZITHROMYCIN"],
                    "reactions": ["Nausea"],
                }
            ),
            "events.faers_safety",
            0,
            2,
        ),
        ("bad1", "{corrupt_faers", "events.faers_safety", 0, 3),
        (
            "bad2",
            json.dumps({"safetyreportid": "", "receivedate": "20260401"}),
            "events.faers_safety",
            0,
            4,
        ),
        (
            "bad3",
            json.dumps({"safetyreportid": "90002", "receivedate": "bad-date"}),
            "events.faers_safety",
            0,
            5,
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

    reasons = {r["error_reason"] for r in dlq_df.select("error_reason").collect()}
    assert reasons == {"MALFORMED_JSON", "MISSING_SAFETYREPORTID", "INVALID_DATE_RECEIVEDATE"}

    silver = project_silver_faers(valid_df, pii_salt=salt).collect()
    assert len(silver) == 1
    assert silver[0]["safetyreportid"] == "90001"
    assert silver[0]["is_death"] is True
    assert silver[0]["primary_product_ndc"] == "0069-3060"
    assert silver[0]["patient_onset_age_token"] == deterministic_token("54", salt)


def test_nadac_scd2_versioning_and_price_delta(local_spark):
    contract = load_schema_contract("nadac_pricing")
    rows = [
        (
            "60687030911",
            json.dumps(
                {
                    "ndc": "60687030911",
                    "ndc_description": "LINEZOLID 600 MG TABLET",
                    "nadac_per_unit": 2.00,
                    "effective_date": "2026-01-01",
                    "pricing_unit": "EA",
                    "otc": "N",
                }
            ),
            "events.nadac_pricing",
            0,
            1,
        ),
        (
            "60687030911",
            json.dumps(
                {
                    "ndc": "60687030911",
                    "ndc_description": "LINEZOLID 600 MG TABLET",
                    "nadac_per_unit": 2.00,
                    "effective_date": "2026-02-01",
                    "pricing_unit": "EA",
                    "otc": "N",
                }
            ),
            "events.nadac_pricing",
            0,
            2,
        ),
        (
            "60687030911",
            json.dumps(
                {
                    "ndc": "60687030911",
                    "ndc_description": "LINEZOLID 600 MG TABLET",
                    "nadac_per_unit": 3.00,
                    "effective_date": "2026-03-01",
                    "pricing_unit": "EA",
                    "otc": "N",
                }
            ),
            "events.nadac_pricing",
            0,
            3,
        ),
    ]
    raw_df = (
        local_spark.createDataFrame(rows, ["kafka_key", "raw_payload", "topic", "partition", "offset"])
        .withColumn("partition", col("partition").cast("int"))
        .withColumn("kafka_timestamp", lit("2026-03-02 10:00:00").cast("timestamp"))
        .withColumn("ingested_at", lit("2026-03-02 10:00:05").cast("timestamp"))
    )

    classified = parse_and_validate_json(raw_df, contract)
    valid_df = classified.filter(col("error_reason").isNull())
    versions = (
        extract_nadac_scd2_versions(valid_df, contract.scd2_tracked_columns)
        .orderBy("effective_from")
        .collect()
    )
    assert len(versions) == 2
    assert versions[0]["is_current"] is False
    assert versions[0]["effective_to"] == versions[1]["effective_from"]
    assert versions[1]["is_current"] is True
    assert versions[1]["prev_nadac_per_unit"] == 2.0
    assert versions[1]["price_change_pct"] == 50.0


def test_rxnorm_contract_projection_and_dedup(local_spark):
    contract = load_schema_contract("rxnorm_map")
    rows = [
        (
            "0069-3060-75",
            json.dumps(
                {
                    "source_ndc": "0069-3060-75",
                    "rxcui": "141962",
                    "ndc_status": "ACTIVE",
                    "concept_name": "azithromycin 250 MG Oral Tablet",
                    "related_ndcs": ["00069306075", "50111078766"],
                    "fetched_at": "2026-04-01T10:00:00+00:00",
                }
            ),
            "events.rxnorm_map",
            0,
            1,
        ),
        (
            "bad-rx",
            json.dumps({"source_ndc": "0069-3060-75", "rxcui": ""}),
            "events.rxnorm_map",
            0,
            2,
        ),
    ]
    raw_df = (
        local_spark.createDataFrame(rows, ["kafka_key", "raw_payload", "topic", "partition", "offset"])
        .withColumn("partition", col("partition").cast("int"))
        .withColumn("kafka_timestamp", lit("2026-04-01 10:00:00").cast("timestamp"))
        .withColumn("ingested_at", lit("2026-04-01 10:00:05").cast("timestamp"))
    )

    classified = parse_and_validate_json(raw_df, contract)
    valid_df = classified.filter(col("error_reason").isNull())
    dlq_df = project_dlq_records(classified.filter(col("error_reason").isNotNull()), contract)
    assert [r["error_reason"] for r in dlq_df.collect()] == ["MISSING_RXCUI"]

    silver = project_silver_rxnorm(valid_df).collect()
    assert len(silver) == 1
    assert silver[0]["source_ndc_digits"] == "0069306075"
    assert silver[0]["source_ndc_11"] == "00069306075"
    assert silver[0]["source_ndc_9"] == "000693060"
    assert silver[0]["related_ndc_count"] == 2


def test_pyspark_hipaa_ndc11_and_ndc9_parity(local_spark):
    samples = [
        ("0003-0893-21",),
        ("11534-176-01",),
        ("11523-8259-3",),
        ("00003-0893-21",),
        ("00054063905",),
        ("0069306075",),
        ("0116-1060",),
        ("63323-760",),
        ("11523-8259",),
        ("000540639",),
        ("invalid-code",),
        ("",),
        (None,),
    ]
    df = local_spark.createDataFrame(samples, "raw_ndc STRING").select(
        col("raw_ndc"),
        ndc_to_hipaa_11_col("raw_ndc").alias("col_ndc11"),
        expr(ndc_to_hipaa_11_sql("raw_ndc")).alias("sql_ndc11"),
        ndc_to_product_9_col("raw_ndc").alias("col_ndc9"),
        expr(ndc_to_product_9_sql("raw_ndc")).alias("sql_ndc9"),
    )
    for row in df.collect():
        expected_11 = normalize_ndc_11(row["raw_ndc"])
        expected_9 = normalize_ndc_9(row["raw_ndc"])
        assert row["col_ndc11"] == expected_11
        assert row["sql_ndc11"] == expected_11
        assert row["col_ndc9"] == expected_9
        assert row["sql_ndc9"] == expected_9

