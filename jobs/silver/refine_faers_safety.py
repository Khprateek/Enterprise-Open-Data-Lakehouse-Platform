"""
Silver Fact Job: `nessie.bronze.raw_faers_safety` -> `nessie.silver.fact_safety_events` + DLQ.

Demonstrates:
  - Incremental Iceberg snapshot reads (`start-snapshot-id`) via `nessie.ops._pipeline_watermarks`
  - YAML Schema Contract Enforcement (`faers_safety.yaml`) + safe Additive Schema Evolution
  - Dead-Letter Queue routing (`nessie.quarantine.dlq_events`) for malformed FAERS records
  - Deterministic PII Tokenization (`patient_onset_age` -> `patient_onset_age_token` + isolated vault)
  - Idempotent Deduplication + `MERGE INTO`
  - Write-Audit-Publish (WAP) on an isolated Nessie branch
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    element_at,
    lit,
    row_number,
    size,
    to_date,
    when,
)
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

BRONZE_FAERS_TABLE = "nessie.bronze.raw_faers_safety"
SILVER_FAERS_TABLE = "nessie.silver.fact_safety_events"
PIPELINE_NAME = "silver_fact_safety_events"


def ensure_silver_faers_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_FAERS_TABLE} (
            safetyreportid STRING,
            receivedate DATE,
            serious STRING,
            seriousness_death STRING,
            seriousness_hospitalization STRING,
            is_serious BOOLEAN,
            is_death BOOLEAN,
            is_hospitalization BOOLEAN,
            occur_country STRING,
            reporter_country STRING,
            patient_sex STRING,
            patient_onset_age_token STRING,
            product_ndcs ARRAY<STRING>,
            medicinal_products ARRAY<STRING>,
            reactions ARRAY<STRING>,
            primary_product_ndc STRING,
            primary_ndc_11 STRING,
            primary_ndc_9 STRING,
            primary_medicinal_product STRING,
            ingested_at TIMESTAMP,
            transformed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(receivedate))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    ensure_iceberg_columns(
        spark,
        SILVER_FAERS_TABLE,
        [("primary_ndc_11", "STRING"), ("primary_ndc_9", "STRING")],
    )
    return SILVER_FAERS_TABLE


def project_silver_faers(valid_df: DataFrame, pii_salt: str) -> DataFrame:
    """Project valid FAERS rows into the typed, PII-tokenized Silver schema and deduplicate."""
    w = Window.partitionBy("safetyreportid").orderBy(
        col("receivedate").desc_nulls_last(), col("ingested_at").desc()
    )
    parsed_date = coalesce(
        to_date(col("d.receivedate")),
        to_date(col("d.receivedate"), "yyyyMMdd"),
    )
    ndcs_col = col("d.product_ndcs")
    prods_col = col("d.medicinal_products")
    primary_ndc_expr = when(size(ndcs_col) > 0, element_at(ndcs_col, 1))

    projected = valid_df.select(
        col("d.safetyreportid").alias("safetyreportid"),
        parsed_date.alias("receivedate"),
        coalesce(col("d.serious"), lit("0")).alias("serious"),
        coalesce(col("d.seriousness_death"), lit("0")).alias("seriousness_death"),
        coalesce(col("d.seriousness_hospitalization"), lit("0")).alias("seriousness_hospitalization"),
        (coalesce(col("d.serious"), lit("0")) == lit("1")).alias("is_serious"),
        (coalesce(col("d.seriousness_death"), lit("0")) == lit("1")).alias("is_death"),
        (coalesce(col("d.seriousness_hospitalization"), lit("0")) == lit("1")).alias(
            "is_hospitalization"
        ),
        col("d.occur_country").alias("occur_country"),
        col("d.reporter_country").alias("reporter_country"),
        col("d.patient_sex").alias("patient_sex"),
        col("d.patient_onset_age").alias("_raw_patient_onset_age"),
        tokenize_spark_column("d.patient_onset_age", pii_salt).alias("patient_onset_age_token"),
        ndcs_col.alias("product_ndcs"),
        prods_col.alias("medicinal_products"),
        col("d.reactions").alias("reactions"),
        primary_ndc_expr.alias("primary_product_ndc"),
        ndc_to_hipaa_11_col(primary_ndc_expr).alias("primary_ndc_11"),
        ndc_to_product_9_col(primary_ndc_expr).alias("primary_ndc_9"),
        when(size(prods_col) > 0, element_at(prods_col, 1)).alias("primary_medicinal_product"),
        col("ingested_at"),
        current_timestamp().alias("transformed_at"),
    )
    return projected.withColumn("_rn", row_number().over(w)).filter(col("_rn") == 1).drop("_rn")


def merge_silver_faers(spark: SparkSession, silver_df: DataFrame, target_table: str) -> None:
    """Idempotently upsert deduplicated FAERS safety events into Iceberg via MERGE INTO."""
    silver_df.drop("_raw_patient_onset_age").createOrReplaceTempView("staged_silver_faers")
    spark.sql(
        f"""
        MERGE INTO {target_table} t
        USING staged_silver_faers s
        ON t.safetyreportid = s.safetyreportid
        WHEN MATCHED THEN UPDATE SET
            receivedate = s.receivedate,
            serious = s.serious,
            seriousness_death = s.seriousness_death,
            seriousness_hospitalization = s.seriousness_hospitalization,
            is_serious = s.is_serious,
            is_death = s.is_death,
            is_hospitalization = s.is_hospitalization,
            occur_country = s.occur_country,
            reporter_country = s.reporter_country,
            patient_sex = s.patient_sex,
            patient_onset_age_token = s.patient_onset_age_token,
            product_ndcs = s.product_ndcs,
            medicinal_products = s.medicinal_products,
            reactions = s.reactions,
            primary_product_ndc = s.primary_product_ndc,
            primary_ndc_11 = s.primary_ndc_11,
            primary_ndc_9 = s.primary_ndc_9,
            primary_medicinal_product = s.primary_medicinal_product,
            transformed_at = s.transformed_at
        WHEN NOT MATCHED THEN INSERT (
            safetyreportid, receivedate, serious, seriousness_death,
            seriousness_hospitalization, is_serious, is_death, is_hospitalization,
            occur_country, reporter_country, patient_sex, patient_onset_age_token,
            product_ndcs, medicinal_products, reactions, primary_product_ndc,
            primary_ndc_11, primary_ndc_9, primary_medicinal_product, ingested_at, transformed_at
        ) VALUES (
            s.safetyreportid, s.receivedate, s.serious, s.seriousness_death,
            s.seriousness_hospitalization, s.is_serious, s.is_death, s.is_hospitalization,
            s.occur_country, s.reporter_country, s.patient_sex, s.patient_onset_age_token,
            s.product_ndcs, s.medicinal_products, s.reactions, s.primary_product_ndc,
            s.primary_ndc_11, s.primary_ndc_9, s.primary_medicinal_product, s.ingested_at, s.transformed_at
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
    contract = load_schema_contract("faers_safety")
    ensure_silver_faers_table(spark)
    ensure_dlq_table(spark)

    evolved = evolve_iceberg_table_additive(spark, SILVER_FAERS_TABLE, contract)
    if evolved:
        print(f"[SCHEMA-EVOLUTION] Added optional columns to {SILVER_FAERS_TABLE}: {evolved}")

    if not spark.catalog.tableExists(BRONZE_FAERS_TABLE):
        print(f"[SILVER-FAERS] Source {BRONZE_FAERS_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, BRONZE_FAERS_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[SILVER-FAERS] Already up to date at snapshot {latest_snap}.")
        return False

    if not force and wm and wm.last_snapshot_id is not None:
        raw_df = (
            spark.read.format("iceberg")
            .option("start-snapshot-id", str(wm.last_snapshot_id))
            .option("end-snapshot-id", str(latest_snap))
            .load(BRONZE_FAERS_TABLE)
        )
    else:
        raw_df = spark.table(BRONZE_FAERS_TABLE)

    classified = parse_and_validate_json(raw_df, contract).persist(StorageLevel.MEMORY_AND_DISK)
    wrote_silver = False
    try:
        valid_df = classified.filter(col("error_reason").isNull())
        dlq_df = classified.filter(col("error_reason").isNotNull())

        dlq_cnt = route_to_dlq(spark, dlq_df, contract)
        if dlq_cnt > 0:
            print(f"[DLQ] Quarantined {dlq_cnt} invalid FAERS record(s) -> {DLQ_TABLE}")

        if not valid_df.isEmpty():
            silver_df = project_silver_faers(valid_df, pii_salt).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            try:
                vault_cnt = register_vault_tokens(
                    spark,
                    silver_df,
                    raw_col="_raw_patient_onset_age",
                    token_col="patient_onset_age_token",
                    entity_domain="faers_safety",
                    field_name="patient_onset_age",
                )
                if vault_cnt > 0:
                    print(f"[PII-VAULT] Registered {vault_cnt} tokenized FAERS age mapping(s).")
                merge_silver_faers(spark, silver_df, SILVER_FAERS_TABLE)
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
    branch = wap.build_wap_branch_name("silver_faers_safety")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Silver-FAERS-Safety-Events", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark, pii_salt=cfg.pii_token_salt)
        if wrote:
            results = run_wap_audits(spark, "silver_audits", tables=[SILVER_FAERS_TABLE])
            print(f"[WAP] All {len(results)} Silver FAERS audit checks PASSED on {branch}.")
            wap.merge_branch(branch, into_branch=cfg.nessie_ref)
            print(f"[WAP] Atomically merged {branch} -> {cfg.nessie_ref}.")
        wap.delete_branch(branch)
        print(f"[WAP] Cleaned up branch {branch}.")
    except Exception:
        print(f"[WAP] FAILED — keeping isolated branch {branch} (`{cfg.nessie_ref}` untouched).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
