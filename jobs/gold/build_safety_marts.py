"""
Gold Serving Mart Job: `nessie.gold.mart_safety_early_warning`.

Aggregates FAERS adverse events (`silver.fact_safety_events`) joined with active NDC
product metadata (`silver.dim_drug_products`) to surface drug-level safety risk signals
(death/hospitalization counts, serious event rate, top MedDRA reactions) via Nessie WAP.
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

SILVER_FAERS_TABLE = "nessie.silver.fact_safety_events"
SILVER_PRODUCTS_TABLE = "nessie.silver.dim_drug_products"
GOLD_SAFETY_TABLE = "nessie.gold.mart_safety_early_warning"
PIPELINE_NAME = "gold_mart_safety_early_warning"


def ensure_gold_safety_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_SAFETY_TABLE} (
            drug_key STRING,
            product_ndc STRING,
            generic_name STRING,
            brand_name STRING,
            manufacturer_name STRING,
            total_reports BIGINT,
            serious_reports BIGINT,
            death_reports BIGINT,
            hospitalization_reports BIGINT,
            serious_rate_pct DOUBLE,
            latest_receive_date DATE,
            top_reactions ARRAY<STRING>,
            risk_signal_level STRING,
            updated_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return GOLD_SAFETY_TABLE


def build_safety_gold_merge_sql(
    faers_table: str = SILVER_FAERS_TABLE,
    products_table: str = SILVER_PRODUCTS_TABLE,
    target_table: str = GOLD_SAFETY_TABLE,
) -> str:
    """Return the drug-level FAERS safety signal MERGE INTO SQL statement."""
    return f"""
        MERGE INTO {target_table} t
        USING (
            WITH active_products AS (
                SELECT
                    product_ndc,
                    product_ndc_9,
                    generic_name,
                    brand_name,
                    labeler_name,
                    ROW_NUMBER() OVER (
                        PARTITION BY COALESCE(product_ndc_9, product_ndc)
                        ORDER BY effective_from DESC
                    ) AS _rn
                FROM {products_table}
                WHERE is_current = true
            ),
            base AS (
                SELECT
                    COALESCE(
                        NULLIF(TRIM(f.primary_product_ndc), ''),
                        UPPER(NULLIF(TRIM(f.primary_medicinal_product), '')),
                        'UNSPECIFIED'
                    ) AS drug_key,
                    NULLIF(TRIM(f.primary_product_ndc), '') AS product_ndc,
                    COALESCE(p.generic_name, f.primary_medicinal_product, 'UNKNOWN') AS generic_name,
                    p.brand_name,
                    p.labeler_name AS manufacturer_name,
                    f.is_serious,
                    f.is_death,
                    f.is_hospitalization,
                    f.receivedate,
                    COALESCE(f.reactions, array()) AS reactions
                FROM {faers_table} f
                LEFT JOIN active_products p
                    ON p._rn = 1
                   AND (
                       (f.primary_ndc_9 IS NOT NULL AND p.product_ndc_9 = f.primary_ndc_9)
                       OR (
                           f.primary_ndc_9 IS NULL
                           AND f.primary_product_ndc IS NOT NULL
                           AND p.product_ndc = f.primary_product_ndc
                       )
                   )
            ),
            agg AS (
                SELECT
                    drug_key,
                    MAX(product_ndc) AS product_ndc,
                    MAX(generic_name) AS generic_name,
                    MAX(brand_name) AS brand_name,
                    MAX(manufacturer_name) AS manufacturer_name,
                    COUNT(*) AS total_reports,
                    SUM(CASE WHEN is_serious THEN 1 ELSE 0 END) AS serious_reports,
                    SUM(CASE WHEN is_death THEN 1 ELSE 0 END) AS death_reports,
                    SUM(CASE WHEN is_hospitalization THEN 1 ELSE 0 END) AS hospitalization_reports,
                    MAX(receivedate) AS latest_receive_date,
                    slice(array_distinct(flatten(collect_list(reactions))), 1, 5) AS top_reactions
                FROM base
                GROUP BY drug_key
            )
            SELECT
                drug_key,
                product_ndc,
                generic_name,
                brand_name,
                manufacturer_name,
                total_reports,
                serious_reports,
                death_reports,
                hospitalization_reports,
                ROUND((serious_reports * 100.0) / GREATEST(total_reports, 1), 2) AS serious_rate_pct,
                latest_receive_date,
                top_reactions,
                CASE
                    WHEN death_reports >= 3
                         OR (serious_reports >= 10 AND (serious_reports * 1.0 / GREATEST(total_reports, 1)) >= 0.7)
                        THEN 'CRITICAL'
                    WHEN death_reports >= 1 OR serious_reports >= 5
                        THEN 'ELEVATED'
                    WHEN serious_reports >= 1
                        THEN 'WATCH'
                    ELSE 'BASELINE'
                END AS risk_signal_level,
                current_timestamp() AS updated_at
            FROM agg
        ) s
        ON t.drug_key = s.drug_key
        WHEN MATCHED THEN UPDATE SET
            product_ndc = s.product_ndc,
            generic_name = s.generic_name,
            brand_name = s.brand_name,
            manufacturer_name = s.manufacturer_name,
            total_reports = s.total_reports,
            serious_reports = s.serious_reports,
            death_reports = s.death_reports,
            hospitalization_reports = s.hospitalization_reports,
            serious_rate_pct = s.serious_rate_pct,
            latest_receive_date = s.latest_receive_date,
            top_reactions = s.top_reactions,
            risk_signal_level = s.risk_signal_level,
            updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            drug_key, product_ndc, generic_name, brand_name, manufacturer_name,
            total_reports, serious_reports, death_reports, hospitalization_reports,
            serious_rate_pct, latest_receive_date, top_reactions, risk_signal_level, updated_at
        ) VALUES (
            s.drug_key, s.product_ndc, s.generic_name, s.brand_name, s.manufacturer_name,
            s.total_reports, s.serious_reports, s.death_reports, s.hospitalization_reports,
            s.serious_rate_pct, s.latest_receive_date, s.top_reactions, s.risk_signal_level, s.updated_at
        )
    """


def run_job(spark: SparkSession, force: bool = False) -> bool:
    ensure_gold_safety_table(spark)
    if not spark.catalog.tableExists(SILVER_FAERS_TABLE):
        print(f"[GOLD-SAFETY] Source {SILVER_FAERS_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, SILVER_FAERS_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[GOLD-SAFETY] Already up to date at Silver snapshot {latest_snap}.")
        return False

    if not spark.catalog.tableExists(SILVER_PRODUCTS_TABLE):
        from jobs.silver.build_scd2_products import ensure_silver_products_table

        ensure_silver_products_table(spark)

    spark.sql(build_safety_gold_merge_sql())
    advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    return True


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("gold_safety_marts")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Gold-Safety-Early-Warning", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "gold_audits", tables=[GOLD_SAFETY_TABLE])
            print(f"[WAP] All {len(results)} Gold Safety Mart audit checks PASSED on {branch}.")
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
