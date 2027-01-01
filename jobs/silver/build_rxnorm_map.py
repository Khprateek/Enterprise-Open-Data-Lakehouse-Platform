"""
Silver Dimension Job: `nessie.bronze.raw_rxnorm_map` -> `nessie.silver.dim_rxnorm_map` + DLQ.

Demonstrates:
  - Incremental Iceberg snapshot reads (`start-snapshot-id`) via `nessie.ops._pipeline_watermarks`
  - YAML Schema Contract Enforcement (`rxnorm_map.yaml`) + safe Additive Schema Evolution
  - Dead-Letter Queue routing (`nessie.quarantine.dlq_events`) for invalid RxNorm mappings
  - Normalized digit-only NDC join keys + clinical equivalent arrays (`related_ndcs`)
  - Idempotent Deduplication + `MERGE INTO` + Write-Audit-Publish (WAP) on Nessie
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    lit,
    regexp_replace,
    row_number,
    size,
    to_timestamp,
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

BRONZE_RXNORM_TABLE = "nessie.bronze.raw_rxnorm_map"
SILVER_RXNORM_TABLE = "nessie.silver.dim_rxnorm_map"
PIPELINE_NAME = "silver_dim_rxnorm_map"


def ensure_silver_rxnorm_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_RXNORM_TABLE} (
            source_ndc STRING,
            source_ndc_digits STRING,
            source_ndc_11 STRING,
            source_ndc_9 STRING,
            rxcui STRING,
            ndc_status STRING,
            concept_name STRING,
            related_ndcs ARRAY<STRING>,
            related_ndc_count INT,
            fetched_at TIMESTAMP,
            ingested_at TIMESTAMP,
            transformed_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    ensure_iceberg_columns(
        spark,
        SILVER_RXNORM_TABLE,
        [("source_ndc_11", "STRING"), ("source_ndc_9", "STRING")],
    )
    return SILVER_RXNORM_TABLE


def project_silver_rxnorm(valid_df: DataFrame) -> DataFrame:
    """Project valid RxNorm mapping rows into the typed Silver schema and deduplicate."""
    w = Window.partitionBy("source_ndc").orderBy(
        col("fetched_at").desc_nulls_last(), col("offset").desc()
    )
    projected = valid_df.select(
        col("d.source_ndc").alias("source_ndc"),
        regexp_replace(col("d.source_ndc"), "[^0-9]", "").alias("source_ndc_digits"),
        ndc_to_hipaa_11_col("d.source_ndc").alias("source_ndc_11"),
        ndc_to_product_9_col("d.source_ndc").alias("source_ndc_9"),
        col("d.rxcui").alias("rxcui"),
        col("d.ndc_status").alias("ndc_status"),
        col("d.concept_name").alias("concept_name"),
        col("d.related_ndcs").alias("related_ndcs"),
        coalesce(size(col("d.related_ndcs")), lit(0)).cast("int").alias("related_ndc_count"),
        coalesce(to_timestamp(col("d.fetched_at")), col("ingested_at")).alias("fetched_at"),
        col("ingested_at"),
        current_timestamp().alias("transformed_at"),
        col("offset"),
    )
    return (
        projected.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn", "offset")
    )


def merge_silver_rxnorm(spark: SparkSession, silver_df: DataFrame, target_table: str) -> None:
    """Idempotently upsert deduplicated RxNorm clinical mappings into Iceberg."""
    silver_df.createOrReplaceTempView("staged_silver_rxnorm")
    spark.sql(
        f"""
        MERGE INTO {target_table} t
        USING staged_silver_rxnorm s
        ON t.source_ndc = s.source_ndc
        WHEN MATCHED THEN UPDATE SET
            source_ndc_digits = s.source_ndc_digits,
            source_ndc_11 = s.source_ndc_11,
            source_ndc_9 = s.source_ndc_9,
            rxcui = s.rxcui,
            ndc_status = s.ndc_status,
            concept_name = s.concept_name,
            related_ndcs = s.related_ndcs,
            related_ndc_count = s.related_ndc_count,
            fetched_at = s.fetched_at,
            transformed_at = s.transformed_at
        WHEN NOT MATCHED THEN INSERT (
            source_ndc, source_ndc_digits, source_ndc_11, source_ndc_9, rxcui, ndc_status,
            concept_name, related_ndcs, related_ndc_count, fetched_at, ingested_at, transformed_at
        ) VALUES (
            s.source_ndc, s.source_ndc_digits, s.source_ndc_11, s.source_ndc_9, s.rxcui, s.ndc_status,
            s.concept_name, s.related_ndcs, s.related_ndc_count, s.fetched_at, s.ingested_at, s.transformed_at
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


def run_job(spark: SparkSession, force: bool = False) -> bool:
    contract = load_schema_contract("rxnorm_map")
    ensure_silver_rxnorm_table(spark)
    ensure_dlq_table(spark)

    evolved = evolve_iceberg_table_additive(spark, SILVER_RXNORM_TABLE, contract)
    if evolved:
        print(f"[SCHEMA-EVOLUTION] Added optional columns to {SILVER_RXNORM_TABLE}: {evolved}")

    if not spark.catalog.tableExists(BRONZE_RXNORM_TABLE):
        print(f"[SILVER-RXNORM] Source {BRONZE_RXNORM_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, BRONZE_RXNORM_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[SILVER-RXNORM] Already up to date at snapshot {latest_snap}.")
        return False

    if not force and wm and wm.last_snapshot_id is not None:
        raw_df = (
            spark.read.format("iceberg")
            .option("start-snapshot-id", str(wm.last_snapshot_id))
            .option("end-snapshot-id", str(latest_snap))
            .load(BRONZE_RXNORM_TABLE)
        )
    else:
        raw_df = spark.table(BRONZE_RXNORM_TABLE)

    classified = parse_and_validate_json(raw_df, contract).persist(StorageLevel.MEMORY_AND_DISK)
    wrote_silver = False
    try:
        valid_df = classified.filter(col("error_reason").isNull())
        dlq_df = classified.filter(col("error_reason").isNotNull())

        dlq_cnt = route_to_dlq(spark, dlq_df, contract)
        if dlq_cnt > 0:
            print(f"[DLQ] Quarantined {dlq_cnt} invalid RxNorm record(s) -> {DLQ_TABLE}")

        if not valid_df.isEmpty():
            silver_df = project_silver_rxnorm(valid_df)
            merge_silver_rxnorm(spark, silver_df, SILVER_RXNORM_TABLE)
            wrote_silver = True

        advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    finally:
        classified.unpersist()

    return wrote_silver


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("silver_rxnorm_map")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Silver-RxNorm-Map", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "silver_audits", tables=[SILVER_RXNORM_TABLE])
            print(f"[WAP] All {len(results)} Silver RxNorm audit checks PASSED on {branch}.")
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
