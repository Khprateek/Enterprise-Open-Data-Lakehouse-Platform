"""
Silver SCD Type 2 Dimension Job: `nessie.bronze.raw_nadac_pricing` -> `nessie.silver.dim_drug_pricing`.

Demonstrates:
  - Incremental Iceberg snapshot reads (`start-snapshot-id`) via `nessie.ops._pipeline_watermarks`
  - YAML Schema Contract Enforcement (`nadac_pricing.yaml`) + DLQ quarantine for malformed/negative prices
  - Multi-version SCD Type 2 price history (`effective_from`, `effective_to`, `is_current`, `record_hash`)
  - Automatic price delta computation (`prev_nadac_per_unit`, `price_change_pct`)
  - Write-Audit-Publish (WAP) on an isolated Project Nessie branch
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    lag,
    lead,
    lit,
    regexp_replace,
    row_number,
    sha2,
    to_date,
    to_timestamp,
    when,
)
from pyspark.sql.functions import round as spark_round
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
from lakehouse.transforms.ndc import (  # noqa: E402
    ndc_to_hipaa_11_col,
    ndc_to_hipaa_11_sql,
    ndc_to_product_9_col,
    ndc_to_product_9_sql,
)

BRONZE_NADAC_TABLE = "nessie.bronze.raw_nadac_pricing"
SILVER_PRICING_TABLE = "nessie.silver.dim_drug_pricing"
PIPELINE_NAME = "silver_dim_drug_pricing"


def ensure_silver_pricing_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_PRICING_TABLE} (
            ndc STRING,
            ndc_digits STRING,
            ndc_11 STRING,
            ndc_9 STRING,
            ndc_description STRING,
            nadac_per_unit DOUBLE,
            prev_nadac_per_unit DOUBLE,
            price_change_pct DOUBLE,
            effective_date DATE,
            pricing_unit STRING,
            pharmacy_type_indicator STRING,
            otc STRING,
            classification_for_rate_setting STRING,
            record_hash STRING,
            effective_from TIMESTAMP,
            effective_to TIMESTAMP,
            is_current BOOLEAN
        ) USING iceberg
        PARTITIONED BY (bucket(8, ndc))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    ensure_iceberg_columns(
        spark,
        SILVER_PRICING_TABLE,
        [("ndc_11", "STRING"), ("ndc_9", "STRING")],
    )
    return SILVER_PRICING_TABLE


def extract_nadac_scd2_versions(valid_df: DataFrame, tracked_cols: tuple[str, ...]) -> DataFrame:
    """
    Build ordered SCD Type 2 price versions per NDC from valid NADAC events.

    Handles both single-date incremental batches and multi-date historical backfills
    while collapsing consecutive identical price hashes.
    """
    parsed_date = coalesce(
        to_date(col("d.effective_date")),
        to_date(col("d.effective_date"), "yyyyMMdd"),
    )
    projected = valid_df.select(
        col("d.ndc").alias("ndc"),
        regexp_replace(col("d.ndc"), "[^0-9]", "").alias("ndc_digits"),
        ndc_to_hipaa_11_col("d.ndc").alias("ndc_11"),
        ndc_to_product_9_col("d.ndc").alias("ndc_9"),
        col("d.ndc_description").alias("ndc_description"),
        col("d.nadac_per_unit").cast("double").alias("nadac_per_unit"),
        parsed_date.alias("effective_date"),
        col("d.pricing_unit").alias("pricing_unit"),
        col("d.pharmacy_type_indicator").alias("pharmacy_type_indicator"),
        col("d.otc").alias("otc"),
        col("d.classification_for_rate_setting").alias("classification_for_rate_setting"),
        col("ingested_at"),
        col("offset"),
    )

    # Deduplicate same (ndc, effective_date) keeping latest offset
    dedup_w = Window.partitionBy("ndc", "effective_date").orderBy(
        col("ingested_at").desc(), col("offset").desc()
    )
    deduped = (
        projected.withColumn("_rn", row_number().over(dedup_w))
        .filter(col("_rn") == 1)
        .drop("_rn", "offset", "ingested_at")
    )

    hash_expr = sha2(
        concat_ws("||", *[coalesce(col(c).cast("string"), lit("<NULL>")) for c in tracked_cols]),
        256,
    )
    with_hash = deduped.withColumn("record_hash", hash_expr).withColumn(
        "effective_from", to_timestamp(col("effective_date"))
    )

    # Collapse consecutive identical hashes per NDC in chronological order
    chron_w = Window.partitionBy("ndc").orderBy(col("effective_from").asc())
    changed = (
        with_hash.withColumn("_prev_hash", lag("record_hash").over(chron_w))
        .filter(col("_prev_hash").isNull() | (col("_prev_hash") != col("record_hash")))
        .drop("_prev_hash")
    )

    ver_w = Window.partitionBy("ndc").orderBy(col("effective_from").asc())
    return (
        changed.withColumn("_ver_rn", row_number().over(ver_w))
        .withColumn("prev_nadac_per_unit", lag("nadac_per_unit").over(ver_w))
        .withColumn(
            "price_change_pct",
            when(
                col("prev_nadac_per_unit").isNotNull() & (col("prev_nadac_per_unit") > lit(0.0)),
                spark_round(
                    ((col("nadac_per_unit") - col("prev_nadac_per_unit")) / col("prev_nadac_per_unit"))
                    * lit(100.0),
                    2,
                ),
            ),
        )
        .withColumn("_next_effective_from", lead("effective_from").over(ver_w))
        .withColumn("effective_to", col("_next_effective_from"))
        .withColumn("is_current", col("_next_effective_from").isNull())
        .drop("_next_effective_from")
    )


def apply_scd2_pricing_merge(
    spark: SparkSession, versions_df: DataFrame, target_table: str
) -> None:
    """Execute atomic SCD Type 2 Iceberg MERGE INTO for NADAC wholesale prices."""
    versions_df.createOrReplaceTempView("staged_nadac_versions")

    spark.sql(
        f"""
        MERGE INTO {target_table} t
        USING (
            -- 1. Expire existing active row if the first incoming version changed & is newer/same
            SELECT
                s.ndc AS merge_key,
                s.ndc,
                s.ndc_digits,
                s.ndc_11,
                s.ndc_9,
                s.ndc_description,
                s.nadac_per_unit,
                s.prev_nadac_per_unit,
                s.price_change_pct,
                s.effective_date,
                s.pricing_unit,
                s.pharmacy_type_indicator,
                s.otc,
                s.classification_for_rate_setting,
                s.record_hash,
                s.effective_from,
                COALESCE(s.effective_to, TIMESTAMP '9999-12-31 00:00:00') AS effective_to,
                s.is_current
            FROM staged_nadac_versions s
            INNER JOIN {target_table} existing
                ON s.ndc = existing.ndc
               AND existing.is_current = true
            WHERE s._ver_rn = 1
              AND existing.record_hash <> s.record_hash
              AND s.effective_from >= existing.effective_from

            UNION ALL

            -- 2. Insert new or changed price versions (skip idempotent first-row replays)
            SELECT
                CAST(NULL AS STRING) AS merge_key,
                s.ndc,
                s.ndc_digits,
                s.ndc_11,
                s.ndc_9,
                s.ndc_description,
                s.nadac_per_unit,
                COALESCE(s.prev_nadac_per_unit, existing.nadac_per_unit) AS prev_nadac_per_unit,
                CASE
                    WHEN s.price_change_pct IS NOT NULL THEN s.price_change_pct
                    WHEN existing.nadac_per_unit IS NOT NULL AND existing.nadac_per_unit > 0
                        THEN ROUND(((s.nadac_per_unit - existing.nadac_per_unit) / existing.nadac_per_unit) * 100.0, 2)
                    ELSE NULL
                END AS price_change_pct,
                s.effective_date,
                s.pricing_unit,
                s.pharmacy_type_indicator,
                s.otc,
                s.classification_for_rate_setting,
                s.record_hash,
                s.effective_from,
                COALESCE(s.effective_to, TIMESTAMP '9999-12-31 00:00:00') AS effective_to,
                s.is_current
            FROM staged_nadac_versions s
            LEFT JOIN {target_table} existing
                ON s.ndc = existing.ndc
               AND existing.is_current = true
            WHERE existing.ndc IS NULL
               OR (
                   s.effective_from >= existing.effective_from
                   AND NOT (s._ver_rn = 1 AND existing.record_hash = s.record_hash)
               )
        ) src
        ON t.ndc = src.merge_key AND t.is_current = true
        WHEN MATCHED THEN UPDATE SET
            t.effective_to = src.effective_from,
            t.is_current = false
        WHEN NOT MATCHED THEN INSERT (
            ndc, ndc_digits, ndc_11, ndc_9, ndc_description, nadac_per_unit, prev_nadac_per_unit,
            price_change_pct, effective_date, pricing_unit, pharmacy_type_indicator,
            otc, classification_for_rate_setting, record_hash, effective_from,
            effective_to, is_current
        ) VALUES (
            src.ndc, src.ndc_digits, src.ndc_11, src.ndc_9, src.ndc_description, src.nadac_per_unit,
            src.prev_nadac_per_unit, src.price_change_pct, src.effective_date,
            src.pricing_unit, src.pharmacy_type_indicator, src.otc,
            src.classification_for_rate_setting, src.record_hash, src.effective_from,
            src.effective_to, src.is_current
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
    contract = load_schema_contract("nadac_pricing")
    ensure_silver_pricing_table(spark)
    ensure_dlq_table(spark)

    evolved = evolve_iceberg_table_additive(spark, SILVER_PRICING_TABLE, contract)
    if evolved:
        print(f"[SCHEMA-EVOLUTION] Added optional columns to {SILVER_PRICING_TABLE}: {evolved}")

    if not spark.catalog.tableExists(BRONZE_NADAC_TABLE):
        print(f"[SILVER-NADAC] Source {BRONZE_NADAC_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, BRONZE_NADAC_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[SILVER-NADAC] Already up to date at snapshot {latest_snap}.")
        return False

    if not force and wm and wm.last_snapshot_id is not None:
        raw_df = (
            spark.read.format("iceberg")
            .option("start-snapshot-id", str(wm.last_snapshot_id))
            .option("end-snapshot-id", str(latest_snap))
            .load(BRONZE_NADAC_TABLE)
        )
    else:
        raw_df = spark.table(BRONZE_NADAC_TABLE)

    classified = (
        parse_and_validate_json(raw_df, contract)
        .withColumn(
            "error_reason",
            when(col("error_reason").isNotNull(), col("error_reason"))
            .when(col("d.nadac_per_unit") < lit(0.0), lit("NEGATIVE_NADAC_PER_UNIT"))
            .otherwise(lit(None).cast("string")),
        )
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    wrote_silver = False
    try:
        valid_df = classified.filter(col("error_reason").isNull())
        dlq_df = classified.filter(col("error_reason").isNotNull())

        dlq_cnt = route_to_dlq(spark, dlq_df, contract)
        if dlq_cnt > 0:
            print(f"[DLQ] Quarantined {dlq_cnt} invalid NADAC record(s) -> {DLQ_TABLE}")

        if not valid_df.isEmpty():
            versions_df = extract_nadac_scd2_versions(valid_df, contract.scd2_tracked_columns)
            if not versions_df.isEmpty():
                apply_scd2_pricing_merge(spark, versions_df, SILVER_PRICING_TABLE)
                wrote_silver = True

        if force:
            spark.sql(
                f"""
                UPDATE {SILVER_PRICING_TABLE}
                SET ndc_11 = {ndc_to_hipaa_11_sql("ndc")},
                    ndc_9 = {ndc_to_product_9_sql("ndc")}
                WHERE ndc_11 IS NULL OR ndc_9 IS NULL
                """
            )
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
    branch = wap.build_wap_branch_name("silver_scd2_pricing")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Silver-SCD2-NADAC-Pricing", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "silver_audits", tables=[SILVER_PRICING_TABLE])
            print(f"[WAP] All {len(results)} Silver NADAC SCD2 audit checks PASSED on {branch}.")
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
