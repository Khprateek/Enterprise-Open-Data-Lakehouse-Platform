"""
Gold Serving Mart Job: `nessie.gold.mart_disruption_command_center`.

Joins live FDA drug shortages & recalls (`silver.fact_disruptions`) with point-in-time
SCD Type 2 product/manufacturer attributes (`silver.dim_drug_products`), computes
severity tiers and 90-day supplier repeat-offender risk metrics, and publishes atomically
via Project Nessie Write-Audit-Publish (WAP).
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql import SparkSession

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_PROJECT_ROOT))
sys.path.insert(0, str(_PROJECT_ROOT / "src"))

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

SILVER_DISRUPTIONS_TABLE = "nessie.silver.fact_disruptions"
SILVER_PRODUCTS_TABLE = "nessie.silver.dim_drug_products"
GOLD_MART_TABLE = "nessie.gold.mart_disruption_command_center"
PIPELINE_NAME = "gold_mart_disruption_command_center"


def ensure_gold_mart_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_MART_TABLE} (
            event_id STRING,
            event_date DATE,
            report_date DATE,
            source_type STRING,
            severity_tier STRING,
            status STRING,
            classification STRING,
            product_ndc STRING,
            generic_name STRING,
            brand_name STRING,
            manufacturer_name STRING,
            dosage_form STRING,
            route STRING,
            marketing_category STRING,
            active_ingredients STRING,
            recall_number STRING,
            reason_for_disruption STRING,
            distribution_pattern STRING,
            firm_state STRING,
            firm_disruption_count_90d BIGINT,
            updated_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(event_date))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return GOLD_MART_TABLE


def build_gold_merge_sql(
    disruptions_table: str = SILVER_DISRUPTIONS_TABLE,
    products_table: str = SILVER_PRODUCTS_TABLE,
    target_table: str = GOLD_MART_TABLE,
) -> str:
    """Return the point-in-time SCD2 join + 90-day supplier risk MERGE INTO SQL statement."""
    return f"""
        MERGE INTO {target_table} t
        USING (
            WITH enriched AS (
                SELECT
                    d.event_id,
                    d.event_date,
                    d.report_date,
                    d.source_type,
                    CASE
                        WHEN d.classification = 'Class I' THEN 'CRITICAL'
                        WHEN d.source_type = 'SHORTAGE' AND LOWER(d.status) IN ('current', 'ongoing') THEN 'HIGH'
                        WHEN d.classification = 'Class II' THEN 'MEDIUM'
                        ELSE 'LOW'
                    END AS severity_tier,
                    d.status,
                    d.classification,
                    d.product_ndc,
                    COALESCE(p.generic_name, d.generic_name, 'UNKNOWN') AS generic_name,
                    p.brand_name,
                    COALESCE(p.labeler_name, d.recalling_firm) AS manufacturer_name,
                    p.dosage_form,
                    p.route,
                    p.marketing_category,
                    p.active_ingredients,
                    d.recall_number,
                    d.reason_for_disruption,
                    d.distribution_pattern,
                    d.firm_state,
                    ROW_NUMBER() OVER (
                        PARTITION BY d.event_id
                        ORDER BY
                            CASE
                                WHEN p.effective_from IS NOT NULL
                                     AND d.event_date BETWEEN CAST(p.effective_from AS DATE) AND CAST(p.effective_to AS DATE)
                                THEN 0
                                WHEN p.is_current = true THEN 1
                                ELSE 2
                            END
                    ) AS _dim_rank
                FROM {disruptions_table} d
                LEFT JOIN {products_table} p
                    ON (
                        d.ndc_9 IS NOT NULL AND p.product_ndc_9 = d.ndc_9
                    ) OR (
                        d.ndc_9 IS NULL AND d.product_ndc IS NOT NULL AND p.product_ndc = d.product_ndc
                    )
            ),
            deduped AS (
                SELECT * FROM enriched WHERE _dim_rank = 1
            )
            SELECT
                event_id,
                event_date,
                report_date,
                source_type,
                severity_tier,
                status,
                classification,
                product_ndc,
                generic_name,
                brand_name,
                manufacturer_name,
                dosage_form,
                route,
                marketing_category,
                active_ingredients,
                recall_number,
                reason_for_disruption,
                distribution_pattern,
                firm_state,
                COUNT(event_id) OVER (
                    PARTITION BY manufacturer_name
                    ORDER BY UNIX_DATE(event_date)
                    RANGE BETWEEN 89 PRECEDING AND CURRENT ROW
                ) AS firm_disruption_count_90d,
                current_timestamp() AS updated_at
            FROM deduped
        ) s
        ON t.event_id = s.event_id
        WHEN MATCHED THEN UPDATE SET
            event_date = s.event_date,
            report_date = s.report_date,
            source_type = s.source_type,
            severity_tier = s.severity_tier,
            status = s.status,
            classification = s.classification,
            product_ndc = s.product_ndc,
            generic_name = s.generic_name,
            brand_name = s.brand_name,
            manufacturer_name = s.manufacturer_name,
            dosage_form = s.dosage_form,
            route = s.route,
            marketing_category = s.marketing_category,
            active_ingredients = s.active_ingredients,
            recall_number = s.recall_number,
            reason_for_disruption = s.reason_for_disruption,
            distribution_pattern = s.distribution_pattern,
            firm_state = s.firm_state,
            firm_disruption_count_90d = s.firm_disruption_count_90d,
            updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            event_id, event_date, report_date, source_type, severity_tier, status,
            classification, product_ndc, generic_name, brand_name, manufacturer_name,
            dosage_form, route, marketing_category, active_ingredients, recall_number,
            reason_for_disruption, distribution_pattern, firm_state,
            firm_disruption_count_90d, updated_at
        ) VALUES (
            s.event_id, s.event_date, s.report_date, s.source_type, s.severity_tier, s.status,
            s.classification, s.product_ndc, s.generic_name, s.brand_name, s.manufacturer_name,
            s.dosage_form, s.route, s.marketing_category, s.active_ingredients, s.recall_number,
            s.reason_for_disruption, s.distribution_pattern, s.firm_state,
            s.firm_disruption_count_90d, s.updated_at
        )
    """


def run_job(spark: SparkSession, force: bool = False) -> bool:
    ensure_gold_mart_table(spark)
    if not spark.catalog.tableExists(SILVER_DISRUPTIONS_TABLE):
        print(f"[GOLD] Source {SILVER_DISRUPTIONS_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, SILVER_DISRUPTIONS_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[GOLD] Already up to date at Silver snapshot {latest_snap}.")
        return False

    # Ensure empty products table exists so LEFT JOIN works even if CDC hasn't loaded yet
    if not spark.catalog.tableExists(SILVER_PRODUCTS_TABLE):
        from jobs.silver.build_scd2_products import ensure_silver_products_table

        ensure_silver_products_table(spark)

    spark.sql(build_gold_merge_sql())
    advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    return True


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("gold_disruption_marts")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Gold-Disruption-Command-Center", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "gold_audits", tables=[GOLD_MART_TABLE])
            print(f"[WAP] All {len(results)} Gold Mart audit checks PASSED on {branch}.")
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
