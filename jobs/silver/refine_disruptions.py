"""
Silver Fact Job: `nessie.bronze.raw_disruptions` -> `nessie.silver.fact_disruptions` + DLQ.

Demonstrates:
  - Incremental Iceberg snapshot reads (`start-snapshot-id`)
  - YAML Schema Contract Enforcement + safe Additive Schema Evolution
  - Dead-Letter Queue routing (`nessie.quarantine.dlq_events`) for poison pills
  - Deterministic PII Tokenization (`firm_address` -> `firm_address_token` + isolated vault)
  - Idempotent Deduplication + `MERGE INTO`
  - Write-Audit-Publish (WAP) on an isolated Nessie branch
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import col, current_timestamp, row_number, to_date
from pyspark.storagelevel import StorageLevel

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.catalog.contracts import (  # noqa: E402
    SchemaContract,
    ensure_iceberg_columns,
    evolve_iceberg_table_additive,
    load_schema_contract,
)
from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.governance.pii_vault import register_vault_tokens  # noqa: E402
from lakehouse.governance.tokenization import tokenize_spark_column  # noqa: E402
from lakehouse.quality.dlq_router import (  # noqa: E402
    DEFAULT_ICEBERG_TBLPROPERTIES,
    DLQ_TABLE,
    ensure_dlq_table,
    parse_and_validate_json,
    project_dlq_records,
)
from lakehouse.quality.wap_auditor import run_wap_audits  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402
from lakehouse.state.watermarks import (  # noqa: E402
    advance_watermark,
    get_latest_iceberg_snapshot_id,
    get_watermark,
)
from lakehouse.transforms.ndc import ndc_to_hipaa_11_col, ndc_to_product_9_col  # noqa: E402

BRONZE_DISRUPTIONS_TABLE = "nessie.bronze.raw_disruptions"
SILVER_DISRUPTIONS_TABLE = "nessie.silver.fact_disruptions"
PIPELINE_NAME = "silver_fact_disruptions"


def ensure_silver_disruptions_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_DISRUPTIONS_TABLE} (
            event_id STRING,
            source_type STRING,
            product_ndc STRING,
            ndc_11 STRING,
            ndc_9 STRING,
            generic_name STRING,
            recall_number STRING,
            status STRING,
            classification STRING,
            recalling_firm STRING,
            firm_address_token STRING,
            firm_city STRING,
            firm_state STRING,
            firm_country STRING,
            reason_for_disruption STRING,
            distribution_pattern STRING,
            code_info STRING,
            event_date DATE,
            report_date DATE,
            ingested_at TIMESTAMP,
            transformed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(event_date))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    ensure_iceberg_columns(
        spark,
        SILVER_DISRUPTIONS_TABLE,
        [("ndc_11", "STRING"), ("ndc_9", "STRING")],
    )
    return SILVER_DISRUPTIONS_TABLE


def project_silver_disruptions(valid_df: DataFrame, pii_salt: str) -> DataFrame:
    """Project valid classified rows into the typed, PII-tokenized Silver schema."""
    w = Window.partitionBy("event_id").orderBy(
        col("report_date").desc_nulls_last(), col("ingested_at").desc()
    )
    projected = valid_df.select(
        col("d.event_id").alias("event_id"),
        col("d.source_type").alias("source_type"),
        col("d.product_ndc").alias("product_ndc"),
        ndc_to_hipaa_11_col("d.product_ndc").alias("ndc_11"),
        ndc_to_product_9_col("d.product_ndc").alias("ndc_9"),
        col("d.generic_name").alias("generic_name"),
        col("d.recall_number").alias("recall_number"),
        col("d.status").alias("status"),
        col("d.classification").alias("classification"),
        col("d.recalling_firm").alias("recalling_firm"),
        col("d.firm_address").alias("_raw_firm_address"),
        tokenize_spark_column("d.firm_address", pii_salt).alias("firm_address_token"),
        col("d.firm_city").alias("firm_city"),
        col("d.firm_state").alias("firm_state"),
        col("d.firm_country").alias("firm_country"),
        col("d.reason_for_disruption").alias("reason_for_disruption"),
        col("d.distribution_pattern").alias("distribution_pattern"),
        col("d.code_info").alias("code_info"),
        to_date(col("d.event_date")).alias("event_date"),
        to_date(col("d.report_date")).alias("report_date"),
        col("ingested_at"),
        current_timestamp().alias("transformed_at"),
    )
    return projected.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")


def merge_silver_disruptions(spark: SparkSession, silver_df: DataFrame, target_table: str) -> None:
    """Idempotently upsert deduplicated disruptions into Iceberg via MERGE INTO."""
    silver_df.drop("_raw_firm_address").createOrReplaceTempView("staged_silver_disruptions")
    spark.sql(
        f"""
        MERGE INTO {target_table} t
        USING staged_silver_disruptions s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET
            source_type = s.source_type,
            product_ndc = s.product_ndc,
            ndc_11 = s.ndc_11,
            ndc_9 = s.ndc_9,
            generic_name = s.generic_name,
            recall_number = s.recall_number,
            status = s.status,
            classification = s.classification,
            recalling_firm = s.recalling_firm,
            firm_address_token = s.firm_address_token,
            firm_city = s.firm_city,
            firm_state = s.firm_state,
            firm_country = s.firm_country,
            reason_for_disruption = s.reason_for_disruption,
            distribution_pattern = s.distribution_pattern,
            code_info = s.code_info,
            event_date = s.event_date,
            report_date = s.report_date,
            transformed_at = s.transformed_at
        WHEN NOT MATCHED THEN INSERT (
            event_id, source_type, product_ndc, ndc_11, ndc_9, generic_name, recall_number, status,
            classification, recalling_firm, firm_address_token, firm_city, firm_state,
            firm_country, reason_for_disruption, distribution_pattern, code_info,
            event_date, report_date, ingested_at, transformed_at
        ) VALUES (
            s.event_id, s.source_type, s.product_ndc, s.ndc_11, s.ndc_9, s.generic_name, s.recall_number, s.status,
            s.classification, s.recalling_firm, s.firm_address_token, s.firm_city, s.firm_state,
            s.firm_country, s.reason_for_disruption, s.distribution_pattern, s.code_info,
            s.event_date, s.report_date, s.ingested_at, s.transformed_at
        )
        """
    )


def route_to_dlq(spark: SparkSession, dlq_df: DataFrame, contract: SchemaContract) -> int:
    ensure_dlq_table(spark)
    projected = project_dlq_records(dlq_df, contract).dropDuplicates(["topic", "partition", "offset"])
    existing = spark.table(DLQ_TABLE).select("topic", "partition", "offset")
    new_bad = projected.join(existing, on=["topic", "partition", "offset"], how="left_anti")
    cnt = new_bad.count()
    if cnt > 0:
        new_bad.coalesce(1).write.format("iceberg").mode("append").save(DLQ_TABLE)
    return cnt


def run_job(spark: SparkSession, pii_salt: str, force: bool = False) -> bool:
    contract = load_schema_contract("drug_disruptions")
    ensure_silver_disruptions_table(spark)
    ensure_dlq_table(spark)

    evolved = evolve_iceberg_table_additive(spark, SILVER_DISRUPTIONS_TABLE, contract)
    if evolved:
        print(f"[SCHEMA-EVOLUTION] Added optional columns to {SILVER_DISRUPTIONS_TABLE}: {evolved}")

    if not spark.catalog.tableExists(BRONZE_DISRUPTIONS_TABLE):
        print(f"[SILVER-DISRUPTIONS] Source {BRONZE_DISRUPTIONS_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, BRONZE_DISRUPTIONS_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[SILVER-DISRUPTIONS] Already up to date at snapshot {latest_snap}.")
        return False

    if not force and wm and wm.last_snapshot_id is not None:
        raw_df = (
            spark.read.format("iceberg")
            .option("start-snapshot-id", str(wm.last_snapshot_id))
            .option("end-snapshot-id", str(latest_snap))
            .load(BRONZE_DISRUPTIONS_TABLE)
        )
    else:
        raw_df = spark.table(BRONZE_DISRUPTIONS_TABLE)

    classified = parse_and_validate_json(raw_df, contract).persist(StorageLevel.MEMORY_AND_DISK)
    wrote_silver = False
    try:
        valid_df = classified.filter(col("error_reason").isNull())
        dlq_df = classified.filter(col("error_reason").isNotNull())

        dlq_cnt = route_to_dlq(spark, dlq_df, contract)
        if dlq_cnt > 0:
            print(f"[DLQ] Quarantined {dlq_cnt} invalid disruption record(s) -> {DLQ_TABLE}")

        if not valid_df.isEmpty():
            silver_df = project_silver_disruptions(valid_df, pii_salt).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            try:
                vault_cnt = register_vault_tokens(
                    spark,
                    silver_df,
                    raw_col="_raw_firm_address",
                    token_col="firm_address_token",
                    entity_domain="drug_disruptions",
                    field_name="firm_address",
                )
                if vault_cnt > 0:
                    print(f"[PII-VAULT] Registered {vault_cnt} tokenized firm address mapping(s).")
                merge_silver_disruptions(spark, silver_df, SILVER_DISRUPTIONS_TABLE)
                wrote_silver = True
            finally:
                silver_df.unpersist()

        advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    finally:
        classified.unpersist()

    return wrote_silver


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("silver_disruptions")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Silver-Drug-Disruptions", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark, pii_salt=cfg.pii_token_salt)
        if wrote:
            results = run_wap_audits(spark, "silver_audits", tables=[SILVER_DISRUPTIONS_TABLE])
            print(f"[WAP] All {len(results)} Silver Disruption audit checks PASSED on {branch}.")
            wap.merge_branch(branch, into_branch=cfg.nessie_ref)
            print(f"[WAP] Atomically merged {branch} -> {cfg.nessie_ref}.")
        wap.delete_branch(branch)
        print(f"[WAP] Cleaned up branch {branch}.")
    except Exception:
        print(f"[WAP] FAILED — keeping isolated branch {branch} for inspection (`{cfg.nessie_ref}` untouched).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
