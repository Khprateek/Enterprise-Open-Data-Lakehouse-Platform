"""
Unified Silver Layer Runner (Single Spark JVM + Single Atomic Nessie WAP Branch).

Runs all 5 Silver curation pipelines in one Spark session:
  1. `bronze.raw_ndc_catalog`   -> `silver.dim_drug_products`   (SCD Type 2)
  2. `bronze.raw_disruptions`   -> `silver.fact_disruptions`    (Contract + DLQ + PII Vault)
  3. `bronze.raw_faers_safety`  -> `silver.fact_safety_events`  (Contract + DLQ + PII Vault)
  4. `bronze.raw_nadac_pricing` -> `silver.dim_drug_pricing`    (Contract + DLQ + SCD Type 2)
  5. `bronze.raw_rxnorm_map`    -> `silver.dim_rxnorm_map`      (Contract + DLQ + Clinical Graph)
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_PROJECT_ROOT))
sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from jobs.silver import (  # noqa: E402
    build_rxnorm_map,
    build_scd2_pricing,
    build_scd2_products,
    refine_disruptions,
    refine_faers_safety,
)
from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.quality.wap_auditor import run_wap_audits  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402

SILVER_PIPELINES = ("products", "disruptions", "faers", "pricing", "rxnorm")


def run_selected_silver(
    spark, pii_salt: str, selected: list[str], force: bool = False
) -> list[str]:
    """Run selected Silver pipelines and return list of Iceberg tables that were updated."""
    updated_tables: list[str] = []
    if "products" in selected and build_scd2_products.run_job(spark, force=force):
        updated_tables.append(build_scd2_products.SILVER_DIM_TABLE)
    if "disruptions" in selected and refine_disruptions.run_job(
        spark, pii_salt=pii_salt, force=force
    ):
        updated_tables.append(refine_disruptions.SILVER_DISRUPTIONS_TABLE)
    if "faers" in selected and refine_faers_safety.run_job(spark, pii_salt=pii_salt, force=force):
        updated_tables.append(refine_faers_safety.SILVER_FAERS_TABLE)
    if "pricing" in selected and build_scd2_pricing.run_job(spark, force=force):
        updated_tables.append(build_scd2_pricing.SILVER_PRICING_TABLE)
    if "rxnorm" in selected and build_rxnorm_map.run_job(spark, force=force):
        updated_tables.append(build_rxnorm_map.SILVER_RXNORM_TABLE)
    return updated_tables


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Unified Silver Lakehouse Runner (Single JVM + WAP)")
    parser.add_argument(
        "--only",
        choices=["all", *SILVER_PIPELINES],
        default="all",
        help="Run all Silver jobs or a single pipeline (default: all)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignore incremental watermarks and backfill all selected Silver tables from Bronze",
    )
    args = parser.parse_args(argv)
    selected = list(SILVER_PIPELINES) if args.only == "all" else [args.only]

    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name(f"silver_{args.only}")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Lakehouse-Silver-Unified", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        updated_tables = run_selected_silver(
            spark, pii_salt=cfg.pii_token_salt, selected=selected, force=args.force
        )
        if updated_tables:
            results = run_wap_audits(spark, "silver_audits", tables=updated_tables)
            print(
                f"[WAP] All {len(results)} Silver audit check(s) PASSED across "
                f"{len(updated_tables)} table(s) on {branch}."
            )
            wap.merge_branch(branch, into_branch=cfg.nessie_ref)
            print(f"[WAP] Atomically merged {branch} -> {cfg.nessie_ref}.")
        else:
            print("[SILVER] All selected Silver tables are already up to date.")
        wap.delete_branch(branch)
        print(f"[WAP] Cleaned up branch {branch}.")
    except Exception:
        print(f"[WAP] FAILED — keeping isolated branch {branch} (`{cfg.nessie_ref}` untouched).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
