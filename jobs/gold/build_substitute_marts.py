"""
Gold Serving Mart Job: `nessie.gold.mart_substitute_recommender`.

Expands NIH RxNorm clinical equivalents (`silver.dim_rxnorm_map`) and ranks unaffected,
non-disrupted candidate NDCs by lowest current CMS NADAC unit price (`silver.dim_drug_pricing`)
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
from lakehouse.transforms.ndc import ndc_to_hipaa_11_sql, ndc_to_product_9_sql  # noqa: E402

SILVER_RXNORM_TABLE = "nessie.silver.dim_rxnorm_map"
SILVER_DISRUPTIONS_TABLE = "nessie.silver.fact_disruptions"
SILVER_PRICING_TABLE = "nessie.silver.dim_drug_pricing"
GOLD_SUBSTITUTE_TABLE = "nessie.gold.mart_substitute_recommender"
PIPELINE_NAME = "gold_mart_substitute_recommender"


def ensure_gold_substitute_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.gold")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GOLD_SUBSTITUTE_TABLE} (
            source_ndc STRING,
            rxcui STRING,
            concept_name STRING,
            candidate_ndc STRING,
            is_same_ndc BOOLEAN,
            candidate_is_disrupted BOOLEAN,
            candidate_nadac_per_unit DOUBLE,
            pricing_unit STRING,
            recommendation_rank INT,
            updated_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return GOLD_SUBSTITUTE_TABLE


def build_substitute_gold_merge_sql(
    rxnorm_table: str = SILVER_RXNORM_TABLE,
    disruptions_table: str = SILVER_DISRUPTIONS_TABLE,
    pricing_table: str = SILVER_PRICING_TABLE,
    target_table: str = GOLD_SUBSTITUTE_TABLE,
) -> str:
    """Return the clinical substitute ranking MERGE INTO SQL statement."""
    cand_ndc11_sql = ndc_to_hipaa_11_sql("cand")
    cand_ndc9_sql = ndc_to_product_9_sql("cand")
    return f"""
        MERGE INTO {target_table} t
        USING (
            WITH expanded AS (
                SELECT DISTINCT
                    r.source_ndc,
                    r.source_ndc_11,
                    r.source_ndc_9,
                    r.source_ndc_digits,
                    r.rxcui,
                    r.concept_name,
                    cand AS candidate_ndc,
                    {cand_ndc11_sql} AS candidate_ndc_11,
                    {cand_ndc9_sql} AS candidate_ndc_9,
                    REGEXP_REPLACE(cand, '[^0-9]', '') AS candidate_ndc_digits
                FROM {rxnorm_table} r
                LATERAL VIEW EXPLODE(
                    CASE
                        WHEN r.related_ndcs IS NOT NULL AND size(r.related_ndcs) > 0
                        THEN r.related_ndcs
                        ELSE array(r.source_ndc)
                    END
                ) exp AS cand
                WHERE cand IS NOT NULL AND TRIM(cand) <> ''
            ),
            disrupted_pkg_ndcs AS (
                SELECT DISTINCT ndc_11
                FROM {disruptions_table}
                WHERE ndc_11 IS NOT NULL
                  AND (
                      source_type = 'RECALL'
                      OR (source_type = 'SHORTAGE' AND LOWER(status) IN ('current', 'ongoing'))
                  )
            ),
            disrupted_prod_ndcs AS (
                SELECT DISTINCT ndc_9
                FROM {disruptions_table}
                WHERE ndc_11 IS NULL
                  AND ndc_9 IS NOT NULL
                  AND (
                      source_type = 'RECALL'
                      OR (source_type = 'SHORTAGE' AND LOWER(status) IN ('current', 'ongoing'))
                  )
            ),
            current_prices AS (
                SELECT
                    ndc_11,
                    nadac_per_unit,
                    pricing_unit,
                    ROW_NUMBER() OVER (PARTITION BY ndc_11 ORDER BY effective_from DESC) AS _rn
                FROM {pricing_table}
                WHERE is_current = true AND ndc_11 IS NOT NULL
            ),
            scored AS (
                SELECT
                    e.source_ndc,
                    e.rxcui,
                    e.concept_name,
                    e.candidate_ndc,
                    CASE
                        WHEN e.source_ndc_11 IS NOT NULL AND e.candidate_ndc_11 IS NOT NULL
                            THEN e.candidate_ndc_11 = e.source_ndc_11
                        WHEN e.source_ndc_11 IS NULL AND e.source_ndc_9 IS NOT NULL AND e.candidate_ndc_9 IS NOT NULL
                            THEN e.candidate_ndc_9 = e.source_ndc_9
                        ELSE e.candidate_ndc_digits = e.source_ndc_digits
                    END AS is_same_ndc,
                    (d_pkg.ndc_11 IS NOT NULL OR d_prod.ndc_9 IS NOT NULL) AS candidate_is_disrupted,
                    p.nadac_per_unit AS candidate_nadac_per_unit,
                    p.pricing_unit
                FROM expanded e
                LEFT JOIN disrupted_pkg_ndcs d_pkg
                    ON e.candidate_ndc_11 IS NOT NULL AND e.candidate_ndc_11 = d_pkg.ndc_11
                LEFT JOIN disrupted_prod_ndcs d_prod
                    ON e.candidate_ndc_9 IS NOT NULL AND e.candidate_ndc_9 = d_prod.ndc_9
                LEFT JOIN current_prices p
                    ON p._rn = 1 AND e.candidate_ndc_11 IS NOT NULL AND e.candidate_ndc_11 = p.ndc_11
            )
            SELECT
                source_ndc,
                rxcui,
                concept_name,
                candidate_ndc,
                is_same_ndc,
                candidate_is_disrupted,
                candidate_nadac_per_unit,
                pricing_unit,
                CAST(
                    ROW_NUMBER() OVER (
                        PARTITION BY source_ndc
                        ORDER BY
                            candidate_is_disrupted ASC,
                            is_same_ndc ASC,
                            candidate_nadac_per_unit ASC NULLS LAST,
                            candidate_ndc ASC
                    ) AS INT
                ) AS recommendation_rank,
                current_timestamp() AS updated_at
            FROM scored
        ) s
        ON t.source_ndc = s.source_ndc AND t.candidate_ndc = s.candidate_ndc
        WHEN MATCHED THEN UPDATE SET
            rxcui = s.rxcui,
            concept_name = s.concept_name,
            is_same_ndc = s.is_same_ndc,
            candidate_is_disrupted = s.candidate_is_disrupted,
            candidate_nadac_per_unit = s.candidate_nadac_per_unit,
            pricing_unit = s.pricing_unit,
            recommendation_rank = s.recommendation_rank,
            updated_at = s.updated_at
        WHEN NOT MATCHED THEN INSERT (
            source_ndc, rxcui, concept_name, candidate_ndc, is_same_ndc,
            candidate_is_disrupted, candidate_nadac_per_unit, pricing_unit,
            recommendation_rank, updated_at
        ) VALUES (
            s.source_ndc, s.rxcui, s.concept_name, s.candidate_ndc, s.is_same_ndc,
            s.candidate_is_disrupted, s.candidate_nadac_per_unit, s.pricing_unit,
            s.recommendation_rank, s.updated_at
        )
    """


def run_job(spark: SparkSession, force: bool = False) -> bool:
    ensure_gold_substitute_table(spark)
    if not spark.catalog.tableExists(SILVER_RXNORM_TABLE):
        print(f"[GOLD-SUBSTITUTE] Source {SILVER_RXNORM_TABLE} missing. Skipping.")
        return False

    latest_snap = get_latest_iceberg_snapshot_id(spark, SILVER_RXNORM_TABLE)
    if latest_snap is None:
        return False

    wm = get_watermark(spark, PIPELINE_NAME)
    if not force and wm and wm.last_snapshot_id == latest_snap:
        print(f"[GOLD-SUBSTITUTE] Already up to date at Silver snapshot {latest_snap}.")
        return False

    if not spark.catalog.tableExists(SILVER_DISRUPTIONS_TABLE):
        from jobs.silver.refine_disruptions import ensure_silver_disruptions_table

        ensure_silver_disruptions_table(spark)
    if not spark.catalog.tableExists(SILVER_PRICING_TABLE):
        from jobs.silver.build_scd2_pricing import ensure_silver_pricing_table

        ensure_silver_pricing_table(spark)

    spark.sql(build_substitute_gold_merge_sql())
    advance_watermark(spark, PIPELINE_NAME, last_snapshot_id=latest_snap)
    return True


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("gold_substitute_marts")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Gold-Substitute-Recommender", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        wrote = run_job(spark)
        if wrote:
            results = run_wap_audits(spark, "gold_audits", tables=[GOLD_SUBSTITUTE_TABLE])
            print(f"[WAP] All {len(results)} Gold Substitute audit checks PASSED on {branch}.")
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
