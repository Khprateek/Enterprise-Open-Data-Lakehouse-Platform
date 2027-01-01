"""
Gold Serving Mart Job: `nessie.gold.mart_shortage_price_impact`.

Correlates CMS NADAC SCD Type 2 wholesale drug pricing (`silver.dim_drug_pricing`) with
active FDA shortages/recalls (`silver.fact_disruptions`) and product metadata
(`silver.dim_drug_products`) to flag price spikes under supply disruption via Nessie WAP.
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

SILVER_PRICING_TABLE = "nessie.silver.dim_drug_pricing"
SILVER_DISRUPTIONS_TABLE = "nessie.silver.fact_disruptions"
SILVER_PRODUCTS_TABLE = "nessie.silver.dim_drug_products"
GOLD_PRICING_TABLE = "nessie.gold.mart_shortage_price_impact"
PIPELINE_NAME = "gold_mart_shortage_price_impact"


def ensure_gold_pricing_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_PRICING_TABLE} (
            ndc STRING,
            ndc_description STRING,
            generic_name STRING,
            manufacturer_name STRING,
            pricing_unit STRING,
            otc STRING,
            current_nadac_per_unit DOUBLE,
            prev_nadac_per_unit DOUBLE,
            price_change_pct DOUBLE,
            min_nadac_per_unit DOUBLE,
            max_nadac_per_unit DOUBLE,
            price_version_count BIGINT,
            current_effective_date DATE,
            active_shortage_count BIGINT,
            recall_count BIGINT,
            has_active_disruption BOOLEAN,
            price_alert_tier STRING,
            updated_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return GOLD_PRICING_TABLE


def build_pricing_gold_merge_sql(
    pricing_table: str = SILVER_PRICING_TABLE,
    disruptions_table: str = SILVER_DISRUPTIONS_TABLE,
    products_table: str = SILVER_PRODUCTS_TABLE,
    target_table: str = GOLD_PRICING_TABLE,
) -> str:
    """Return the NADAC price-impact + shortage correlation MERGE INTO SQL statement."""
    return f"""
        MERGE INTO {target_table} t
        USING (
            WITH price_history AS (
                SELECT
                    ndc,
                    MIN(nadac_per_unit) AS min_nadac_per_unit,
                    MAX(nadac_per_unit) AS max_nadac_per_unit,
                    COUNT(*) AS price_version_count
                FROM {pricing_table}
                GROUP BY ndc
            ),
            current_prices AS (
                SELECT
                    p.ndc,
                    p.ndc_11,
                    p.ndc_9,
                    p.ndc_description,
                    p.nadac_per_unit AS current_nadac_per_unit,
                    p.prev_nadac_per_unit,
                    p.price_change_pct,
                    p.effective_date AS current_effective_date,
                    p.pricing_unit,
                    p.otc
                FROM {pricing_table} p
                WHERE p.is_current = true
            ),
            disruption_by_ndc11 AS (
                SELECT
                    ndc_11,
                    SUM(
                        CASE
                            WHEN source_type = 'SHORTAGE' AND LOWER(status) IN ('current', 'ongoing')
                            THEN 1 ELSE 0
                        END
                    ) AS active_shortage_count,
                    SUM(CASE WHEN source_type = 'RECALL' THEN 1 ELSE 0 END) AS recall_count
                FROM {disruptions_table}
                WHERE ndc_11 IS NOT NULL
                GROUP BY ndc_11
            ),
            disruption_by_ndc9 AS (
                SELECT
                    ndc_9,
                    SUM(
                        CASE
                            WHEN source_type = 'SHORTAGE' AND LOWER(status) IN ('current', 'ongoing')
                            THEN 1 ELSE 0
                        END
                    ) AS active_shortage_count,
                    SUM(CASE WHEN source_type = 'RECALL' THEN 1 ELSE 0 END) AS recall_count
                FROM {disruptions_table}
                WHERE ndc_9 IS NOT NULL
                GROUP BY ndc_9
            ),
            active_products AS (
                SELECT
                    product_ndc_9,
                    generic_name,
                    labeler_name,
                    ROW_NUMBER() OVER (
                        PARTITION BY product_ndc_9
                        ORDER BY effective_from DESC
                    ) AS _rn
                FROM {products_table}
                WHERE is_current = true AND product_ndc_9 IS NOT NULL
            ),
            joined AS (
                SELECT
                    c.ndc,
                    c.ndc_description,
                    COALESCE(prod.generic_name, SPLIT(c.ndc_description, ' ')[0], 'UNKNOWN') AS generic_name,
                    prod.labeler_name AS manufacturer_name,
                    c.pricing_unit,
                    c.otc,
                    c.current_nadac_per_unit,
                    c.prev_nadac_per_unit,
                    c.price_change_pct,
                    h.min_nadac_per_unit,
                    h.max_nadac_per_unit,
                    h.price_version_count,
                    c.current_effective_date,
                    COALESCE(d11.active_shortage_count, d9.active_shortage_count, 0) AS active_shortage_count,
                    COALESCE(d11.recall_count, d9.recall_count, 0) AS recall_count,
                    (
                        COALESCE(d11.active_shortage_count, d9.active_shortage_count, 0)
                        + COALESCE(d11.recall_count, d9.recall_count, 0)
                    ) > 0 AS has_active_disruption
                FROM current_prices c
                INNER JOIN price_history h ON c.ndc = h.ndc
                LEFT JOIN disruption_by_ndc11 d11
                    ON c.ndc_11 IS NOT NULL AND d11.ndc_11 = c.ndc_11
                LEFT JOIN disruption_by_ndc9 d9
                    ON c.ndc_9 IS NOT NULL AND d9.ndc_9 = c.ndc_9
                LEFT JOIN active_products prod
                    ON prod._rn = 1
                   AND c.ndc_9 IS NOT NULL
                   AND prod.product_ndc_9 = c.ndc_9
            ),
            deduped AS (
                SELECT
                    *,
                    ROW_NUMBER() OVER (PARTITION BY ndc ORDER BY manufacturer_name NULLS LAST) AS _rn
                FROM joined
            )
            SELECT
                ndc,
                ndc_description,
                generic_name,
                manufacturer_name,
                pricing_unit,
                otc,
                current_nadac_per_unit,
                prev_nadac_per_unit,
                price_change_pct,
                min_nadac_per_unit,
                max_nadac_per_unit,
                price_version_count,
                current_effective_date,
                active_shortage_count,
                recall_count,
                has_active_disruption,
                CASE
                    WHEN has_active_disruption AND COALESCE(price_change_pct, 0.0) >= 10.0
                        THEN 'SPIKE_UNDER_SHORTAGE'
                    WHEN has_active_disruption
                        THEN 'SHORTAGE_MONITOR'
                    WHEN COALESCE(price_change_pct, 0.0) >= 10.0
                        THEN 'PRICE_DRIFT'
                    ELSE 'STABLE'
                END AS price_alert_tier,
                current_timestamp() AS updated_at
            FROM deduped
            WHERE _rn = 1
        ) s
        ON t.ndc = s.ndc
        WHEN MATCHED THEN UPDATE SET
            ndc_description = s.ndc_description,
            generic_name = s.generic_name,
            manufacturer_name = s.manufacturer_name,
            pricing_unit = s.pricing_unit,
            otc = s.otc,
            current_nadac_per_unit = s.current_nadac_per_unit,
            prev_nadac_per_unit = s.prev_nadac_per_unit,
            price_change_pct = s.price_change_pct,
            min_nadac_per_unit = s.min_nadac_per_unit,
            max_nadac_per_unit = s.max_nadac_per_unit,
            price_version_count = s.price_version_count,
            current_effective_date = s.current_effective_date,
            active_shortage_count = s.active_shortage_count,
            recall_count = s.recall_count,
            has_active_disruption = s.has_active_disruption,
            price_alert_tier = s.price_alert_tier,
            updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            ndc, ndc_description, generic_name, manufacturer_name, pricing_unit, otc,
            current_nadac_per_unit, prev_nadac_per_unit, price_change_pct,
            min_nadac_per_unit, max_nadac_per_unit, price_version_count,
            current_effective_date, active_shortage_count, recall_count,
            has_active_disruption, price_alert_tier, updated_at
        ) VALUES (
            s.ndc, s.ndc_description, s.generic_name, s.manufacturer_name, s.pricing_unit, s.otc,
            s.current_nadac_per_unit, s.prev_nadac_per_unit, s.price_change_pct,
            s.min_nadac_per_unit, s.max_nadac_per_unit, s.price_version_count,
            s.current_effective_date, s.active_shortage_count, s.recall_count,
            s.has_active_disruption, s.price_alert_tier, s.updated_at
        )
    """


def run_job(spark: SparkSession, force: bool = False) -> bool:
    ensure_gold_pricing_table(spark)
    if not spark.catalog.tableExists(SILVER_PRICING_TABLE):
        print(f"[GOLD-PRICING] Source {SILVER_PRICING_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, SILVER_PRICING_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[GOLD-PRICING] Already up to date at Silver snapshot {latest_snap}.")
        return False

    if not spark.catalog.tableExists(SILVER_DISRUPTIONS_TABLE):
        from jobs.silver.refine_disruptions import ensure_silver_disruptions_table

        ensure_silver_disruptions_table(spark)
    if not spark.catalog.tableExists(SILVER_PRODUCTS_TABLE):
        from jobs.silver.build_scd2_products import ensure_silver_products_table

        ensure_silver_products_table(spark)

    spark.sql(build_pricing_gold_merge_sql())
    advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    return True


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("gold_pricing_marts")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Gold-Shortage-Price-Impact", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "gold_audits", tables=[GOLD_PRICING_TABLE])
            print(f"[WAP] All {len(results)} Gold Pricing Mart audit checks PASSED on {branch}.")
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
