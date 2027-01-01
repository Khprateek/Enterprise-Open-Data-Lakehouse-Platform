"""
Unified Gold Layer Runner (Single Spark JVM + Single Atomic Nessie WAP Branch).

Builds all 4 Gold analytical serving marts in one Spark session:
  1. `gold.mart_disruption_command_center`
  2. `gold.mart_safety_early_warning`
  3. `gold.mart_shortage_price_impact`
  4. `gold.mart_substitute_recommender`
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_PROJECT_ROOT))
sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from jobs.gold import (  # noqa: E402
    build_disruption_marts,
    build_pricing_marts,
    build_safety_marts,
    build_substitute_marts,
)
from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.quality.wap_auditor import run_wap_audits  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402

GOLD_PIPELINES = ("disruptions", "safety", "pricing", "substitutes")


def run_selected_gold(spark, selected: list[str], force: bool = False) -> list[str]:
    """Run selected Gold marts and return list of Iceberg tables that were updated."""
    updated_tables: list[str] = []
    if "disruptions" in selected and build_disruption_marts.run_job(spark, force=force):
        updated_tables.append(build_disruption_marts.GOLD_MART_TABLE)
    if "safety" in selected and build_safety_marts.run_job(spark, force=force):
        updated_tables.append(build_safety_marts.GOLD_SAFETY_TABLE)
    if "pricing" in selected and build_pricing_marts.run_job(spark, force=force):
        updated_tables.append(build_pricing_marts.GOLD_PRICING_TABLE)
    if "substitutes" in selected and build_substitute_marts.run_job(spark, force=force):
        updated_tables.append(build_substitute_marts.GOLD_SUBSTITUTE_TABLE)
    return updated_tables


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Unified Gold Mart Runner (Single JVM + WAP)")
    parser.add_argument(
        "--only",
        choices=["all", *GOLD_PIPELINES],
        default="all",
        help="Run all Gold marts or a single mart (default: all)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Ignore incremental watermarks and recompute all selected Gold marts",
    )
    args = parser.parse_args(argv)
    selected = list(GOLD_PIPELINES) if args.only == "all" else [args.only]

    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name(f"gold_{args.only}")

    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[WAP] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Lakehouse-Gold-Unified", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        updated_tables = run_selected_gold(spark, selected=selected, force=args.force)
        if updated_tables:
            results = run_wap_audits(spark, "gold_audits", tables=updated_tables)
            print(
                f"[WAP] All {len(results)} Gold audit check(s) PASSED across "
                f"{len(updated_tables)} mart(s) on {branch}."
            )
            wap.merge_branch(branch, into_branch=cfg.nessie_ref)
            print(f"[WAP] Atomically merged {branch} -> {cfg.nessie_ref}.")
        else:
            print("[GOLD] All selected Gold marts are already up to date.")
        wap.delete_branch(branch)
        print(f"[WAP] Cleaned up branch {branch}.")
    except Exception:
        print(f"[WAP] FAILED — keeping isolated branch {branch} (`{cfg.nessie_ref}` untouched).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
