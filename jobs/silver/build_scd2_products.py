"""
Silver SCD Type 2 Dimension Job: `nessie.bronze.raw_ndc_catalog` -> `nessie.silver.dim_drug_products`.

Demonstrates:
  - Incremental Iceberg snapshot reads (`start-snapshot-id`) via `nessie.ops._pipeline_watermarks`
  - Hash-based change detection (`record_hash` across tracked YAML contract attributes)
  - True SCD Type 2 history (`effective_from`, `effective_to`, `is_current`, `is_deleted`)
  - Write-Audit-Publish (WAP) on an isolated Project Nessie branch with declarative audits
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql.functions import (
    coalesce,
    col,
    concat_ws,
    from_json,
    lit,
    row_number,
    sha2,
    to_timestamp,
)
from pyspark.sql.types import BooleanType, StringType, StructField, StructType

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.catalog.contracts import ensure_iceberg_columns, load_schema_contract  # noqa: E402
from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES  # noqa: E402
from lakehouse.quality.wap_auditor import run_wap_audits  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402
from lakehouse.state.watermarks import (  # noqa: E402
    advance_watermark,
    get_latest_iceberg_snapshot_id,
    get_watermark,
)
from lakehouse.transforms.ndc import ndc_to_product_9_col, ndc_to_product_9_sql  # noqa: E402

BRONZE_NDC_TABLE = "nessie.bronze.raw_ndc_catalog"
SILVER_DIM_TABLE = "nessie.silver.dim_drug_products"
PIPELINE_NAME = "silver_dim_drug_products"

NDC_EVENT_SCHEMA = StructType(
    [
        StructField("product_ndc", StringType(), True),
        StructField("generic_name", StringType(), True),
        StructField("brand_name", StringType(), True),
        StructField("labeler_name", StringType(), True),
        StructField("dosage_form", StringType(), True),
        StructField("route", StringType(), True),
        StructField("product_type", StringType(), True),
        StructField("marketing_category", StringType(), True),
        StructField("marketing_start_date", StringType(), True),
        StructField("marketing_end_date", StringType(), True),
        StructField("active_ingredients", StringType(), True),
        StructField("packaging_ndcs", StringType(), True),
        StructField("application_number", StringType(), True),
        StructField("finished", BooleanType(), True),
        StructField("change_op", StringType(), True),
        StructField("event_ts", StringType(), True),
    ]
)


def ensure_silver_products_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.silver")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {SILVER_DIM_TABLE} (
            product_ndc STRING,
            product_ndc_9 STRING,
            generic_name STRING,
            brand_name STRING,
            labeler_name STRING,
            dosage_form STRING,
            route STRING,
            product_type STRING,
            marketing_category STRING,
            marketing_start_date STRING,
            marketing_end_date STRING,
            active_ingredients STRING,
            packaging_ndcs STRING,
            application_number STRING,
            finished BOOLEAN,
            record_hash STRING,
            effective_from TIMESTAMP,
            effective_to TIMESTAMP,
            is_current BOOLEAN,
            is_deleted BOOLEAN
        ) USING iceberg
        PARTITIONED BY (bucket(8, product_ndc))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    ensure_iceberg_columns(spark, SILVER_DIM_TABLE, [("product_ndc_9", "STRING")])
    return SILVER_DIM_TABLE


def extract_latest_ndc_changes(raw_df: DataFrame, tracked_cols: tuple[str, ...]) -> DataFrame:
    """Parse raw NDC JSON events, compute SCD2 SHA-256 record_hash, and keep latest state per NDC."""
    parsed = (
        raw_df.select(
            from_json(col("raw_payload"), NDC_EVENT_SCHEMA).alias("d"),
            col("offset"),
            col("ingested_at"),
        )
        .select(
            col("d.product_ndc").alias("product_ndc"),
            ndc_to_product_9_col("d.product_ndc").alias("product_ndc_9"),
            col("d.generic_name").alias("generic_name"),
            col("d.brand_name").alias("brand_name"),
            col("d.labeler_name").alias("labeler_name"),
            col("d.dosage_form").alias("dosage_form"),
            col("d.route").alias("route"),
            col("d.product_type").alias("product_type"),
            col("d.marketing_category").alias("marketing_category"),
            col("d.marketing_start_date").alias("marketing_start_date"),
            col("d.marketing_end_date").alias("marketing_end_date"),
            col("d.active_ingredients").alias("active_ingredients"),
            col("d.packaging_ndcs").alias("packaging_ndcs"),
            col("d.application_number").alias("application_number"),
            coalesce(col("d.finished"), lit(True)).alias("finished"),
            coalesce(col("d.change_op"), lit("UPSERT")).alias("change_op"),
            coalesce(to_timestamp(col("d.event_ts")), col("ingested_at")).alias("event_ts"),
            col("offset"),
        )
        .filter(
            col("product_ndc").isNotNull()
            & col("generic_name").isNotNull()
            & col("labeler_name").isNotNull()
        )
    )

    hash_expr = sha2(
        concat_ws("||", *[coalesce(col(c).cast("string"), lit("<NULL>")) for c in tracked_cols]),
        256,
    )
    with_hash = parsed.withColumn("record_hash", hash_expr)

    w = Window.partitionBy("product_ndc").orderBy(col("event_ts").desc(), col("offset").desc())
    return (
        with_hash.withColumn("_rn", row_number().over(w))
        .filter(col("_rn") == 1)
        .drop("_rn", "offset")
    )


def apply_scd2_merge(spark: SparkSession, changes_df: DataFrame, target_table: str) -> None:
    """Execute atomic SCD Type 2 Iceberg MERGE INTO using the staged-union pattern."""
    changes_df.createOrReplaceTempView("staged_ndc_changes")

    spark.sql(
        f"""
        MERGE INTO {target_table} t
        USING (
            -- 1. Existing active keys that changed or were deleted -> expire old version
            SELECT
                s.product_ndc AS merge_key,
                s.*
            FROM staged_ndc_changes s
            INNER JOIN {target_table} existing
                ON s.product_ndc = existing.product_ndc
               AND existing.is_current = true
            WHERE s.change_op = 'DELETE'
               OR existing.record_hash <> s.record_hash

            UNION ALL

            -- 2. New keys OR changed attributes -> NULL merge_key forces INSERT of new active version
            SELECT
                CAST(NULL AS STRING) AS merge_key,
                s.*
            FROM staged_ndc_changes s
            LEFT JOIN {target_table} existing
                ON s.product_ndc = existing.product_ndc
               AND existing.is_current = true
            WHERE s.change_op <> 'DELETE'
              AND (existing.product_ndc IS NULL OR existing.record_hash <> s.record_hash)
        ) src
        ON t.product_ndc = src.merge_key AND t.is_current = true
        WHEN MATCHED THEN UPDATE SET
            t.effective_to = src.event_ts,
            t.is_current = false,
            t.is_deleted = CASE WHEN src.change_op = 'DELETE' THEN true ELSE t.is_deleted END
        WHEN NOT MATCHED THEN INSERT (
            product_ndc, product_ndc_9, generic_name, brand_name, labeler_name, dosage_form, route,
            product_type, marketing_category, marketing_start_date, marketing_end_date,
            active_ingredients, packaging_ndcs, application_number, finished,
            record_hash, effective_from, effective_to, is_current, is_deleted
        ) VALUES (
            src.product_ndc, src.product_ndc_9, src.generic_name, src.brand_name, src.labeler_name,
            src.dosage_form, src.route, src.product_type, src.marketing_category,
            src.marketing_start_date, src.marketing_end_date, src.active_ingredients,
            src.packaging_ndcs, src.application_number, src.finished,
            src.record_hash, src.event_ts, TIMESTAMP '9999-12-31 00:00:00',
            true, false
        )
        """
    )


def run_job(spark: SparkSession, force: bool = False) -> bool:
    contract = load_schema_contract("ndc_products")
    ensure_silver_products_table(spark)

    if not spark.catalog.tableExists(BRONZE_NDC_TABLE):
        print(f"[SILVER-SCD2] Source table {BRONZE_NDC_TABLE} does not exist yet. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, BRONZE_NDC_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[SILVER-SCD2] Already up to date at snapshot {latest_snap}.")
        return False

    if not force and wm and wm.last_snapshot_id is not None:
        raw_df = (
            spark.read.format("iceberg")
            .option("start-snapshot-id", str(wm.last_snapshot_id))
            .option("end-snapshot-id", str(latest_snap))
            .load(BRONZE_NDC_TABLE)
        )
    else:
        raw_df = spark.table(BRONZE_NDC_TABLE)

    changes_df = extract_latest_ndc_changes(raw_df, contract.scd2_tracked_columns)
    if changes_df.isEmpty():
        advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
        return False

    apply_scd2_merge(spark, changes_df, SILVER_DIM_TABLE)
    if force:
        spark.sql(
            f"""
            UPDATE {SILVER_DIM_TABLE}
            SET product_ndc_9 = {ndc_to_product_9_sql("product_ndc")}
            WHERE product_ndc_9 IS NULL AND product_ndc IS NOT NULL
            """
        )
    advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    return True


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("silver_scd2_products")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Silver-SCD2-Drug-Products", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "silver_audits", tables=[SILVER_DIM_TABLE])
            print(f"[WAP] All {len(results)} Silver SCD2 audit checks PASSED on {branch}.")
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
