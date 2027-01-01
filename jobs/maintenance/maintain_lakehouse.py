"""
Unified Iceberg Lakehouse Maintenance Job (Single Spark JVM):
  1. Verifies Nessie single-branch safety (`main` only) before table-level GC.
  2. Expires old snapshots (24h retention, keep >= 10) + removes orphan files (>= 72h floor).
  3. Compacts Bronze/DLQ/Vault via bin-packing and optimizes Silver/Gold via Z-Order clustering.
  4. Rewrites manifest trees (`rewrite_manifests`) for sub-second DuckDB/Spark planning.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402


@dataclass(frozen=True)
class TablePolicy:
    table: str
    zorder_columns: tuple[str, ...] = ()
    target_file_size_bytes: int = 134_217_728  # 128 MB
    min_input_files: int = 2


@dataclass(frozen=True)
class MaintenanceConfig:
    snapshot_retention_hours: int = 24
    snapshot_retain_last: int = 10
    orphan_retention_hours: int = 72
    dry_run: bool = False
    rewrite_all: bool = False
    allow_unsafe_multi_branch_gc: bool = False

    @classmethod
    def from_env(cls, dry_run_override: bool = False) -> MaintenanceConfig:
        snap_hrs = int(os.getenv("SNAPSHOT_RETENTION_HOURS", "24"))
        retain_last = int(os.getenv("SNAPSHOT_RETAIN_LAST", "10"))
        orphan_hrs = int(os.getenv("ORPHAN_RETENTION_HOURS", "72"))
        dry_run = dry_run_override or os.getenv("ICEBERG_GC_DRY_RUN", "false").lower() in {
            "1",
            "true",
            "yes",
        }
        rewrite_all = os.getenv("ICEBERG_REWRITE_ALL", "false").lower() in {"1", "true", "yes"}
        allow_unsafe = os.getenv("NESSIE_ALLOW_UNSAFE_GC", "false").lower() in {"1", "true", "yes"}
        if snap_hrs < 1:
            raise ValueError("SNAPSHOT_RETENTION_HOURS must be >= 1")
        if retain_last < 1:
            raise ValueError("SNAPSHOT_RETAIN_LAST must be >= 1")
        if orphan_hrs < 24:
            raise ValueError("ORPHAN_RETENTION_HOURS must be >= 24 (72h recommended)")
        return cls(
            snapshot_retention_hours=snap_hrs,
            snapshot_retain_last=retain_last,
            orphan_retention_hours=orphan_hrs,
            dry_run=dry_run,
            rewrite_all=rewrite_all,
            allow_unsafe_multi_branch_gc=allow_unsafe,
        )


TABLE_POLICIES: tuple[TablePolicy, ...] = (
    TablePolicy("nessie.bronze.raw_ndc_catalog"),
    TablePolicy("nessie.bronze.raw_disruptions"),
    TablePolicy("nessie.bronze.raw_faers_safety"),
    TablePolicy("nessie.bronze.raw_nadac_pricing"),
    TablePolicy("nessie.bronze.raw_rxnorm_map"),
    TablePolicy("nessie.quarantine.dlq_events"),
    TablePolicy("nessie.governance.pii_token_vault"),
    TablePolicy("nessie.governance.gdpr_erasure_audit"),
    TablePolicy("nessie.ops._pipeline_watermarks"),
    TablePolicy("nessie.silver.dim_drug_products", zorder_columns=("product_ndc", "labeler_name")),
    TablePolicy("nessie.silver.fact_disruptions", zorder_columns=("product_ndc", "recalling_firm")),
    TablePolicy(
        "nessie.silver.fact_safety_events", zorder_columns=("primary_product_ndc", "occur_country")
    ),
    TablePolicy("nessie.silver.dim_drug_pricing", zorder_columns=("ndc", "effective_from")),
    TablePolicy("nessie.silver.dim_rxnorm_map", zorder_columns=("rxcui", "source_ndc")),
    TablePolicy(
        "nessie.gold.mart_disruption_command_center",
        zorder_columns=("product_ndc", "manufacturer_name"),
    ),
    TablePolicy(
        "nessie.gold.mart_safety_early_warning",
        zorder_columns=("risk_signal_level", "drug_key"),
    ),
    TablePolicy(
        "nessie.gold.mart_shortage_price_impact",
        zorder_columns=("price_alert_tier", "ndc"),
    ),
    TablePolicy(
        "nessie.gold.mart_substitute_recommender",
        zorder_columns=("source_ndc", "rxcui"),
    ),
)


def check_nessie_single_branch_safe(
    nessie_uri: str, expected_ref: str = "main"
) -> tuple[bool, list[str], str]:
    try:
        refs = [r.name for r in NessieWapClient(nessie_uri).list_references()]
        if not refs:
            return False, [], "Nessie returned no references; blocking GC."
        extras = [r for r in refs if r != expected_ref]
        if extras:
            return (
                False,
                refs,
                f"Additional Nessie refs active ({', '.join(extras)}); skipping GC to protect branches/tags.",
            )
        return True, refs, f"Verified single active Nessie ref ({expected_ref})."
    except Exception as exc:
        return False, [], f"Unable to verify Nessie branches: {exc}"


def build_maintenance_statements(
    policy: TablePolicy,
    cfg: MaintenanceConfig,
    run_gc: bool = True,
    now_utc: datetime | None = None,
) -> list[tuple[str, str]]:
    """Build ordered SQL: expire_snapshots -> remove_orphan_files -> rewrite_data_files -> rewrite_manifests."""
    now = now_utc or datetime.now(timezone.utc)
    stmts: list[tuple[str, str]] = []

    if run_gc:
        expire_ts = (now - timedelta(hours=cfg.snapshot_retention_hours)).strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )
        orphan_ts = (now - timedelta(hours=cfg.orphan_retention_hours)).strftime(
            "%Y-%m-%d %H:%M:%S.%f"
        )
        dry_sql = "true" if cfg.dry_run else "false"
        if not cfg.dry_run:
            stmts.append(
                (
                    "expire_snapshots",
                    f"CALL nessie.system.expire_snapshots("
                    f"table => '{policy.table}', "
                    f"older_than => TIMESTAMP '{expire_ts}', "
                    f"retain_last => {cfg.snapshot_retain_last})",
                )
            )
        stmts.append(
            (
                "remove_orphan_files",
                f"CALL nessie.system.remove_orphan_files("
                f"table => '{policy.table}', "
                f"older_than => TIMESTAMP '{orphan_ts}', "
                f"dry_run => {dry_sql})",
            )
        )

    opts = [
        f"'target-file-size-bytes', '{policy.target_file_size_bytes}'",
        f"'min-input-files', '{policy.min_input_files}'",
        "'partial-progress.enabled', 'true'",
    ]
    if cfg.rewrite_all:
        opts.append("'rewrite-all', 'true'")
    opts_sql = f"map({', '.join(opts)})"

    if policy.zorder_columns:
        cols_str = ", ".join(policy.zorder_columns)
        stmts.append(
            (
                f"rewrite_data_files_zorder({cols_str})",
                f"CALL nessie.system.rewrite_data_files("
                f"table => '{policy.table}', "
                f"strategy => 'sort', "
                f"sort_order => 'zorder({cols_str})', "
                f"options => {opts_sql})",
            )
        )
    else:
        stmts.append(
            (
                "rewrite_data_files_binpack",
                f"CALL nessie.system.rewrite_data_files("
                f"table => '{policy.table}', "
                f"strategy => 'binpack', "
                f"options => {opts_sql})",
            )
        )

    stmts.append(
        ("rewrite_manifests", f"CALL nessie.system.rewrite_manifests(table => '{policy.table}')")
    )
    return stmts


def run_maintenance(
    spark,
    cfg: MaintenanceConfig,
    nessie_uri: str,
    nessie_ref: str = "main",
    policies: tuple[TablePolicy, ...] = TABLE_POLICIES,
    now_utc: datetime | None = None,
) -> list[str]:
    safe, _, msg = check_nessie_single_branch_safe(nessie_uri, expected_ref=nessie_ref)
    run_gc = safe or cfg.allow_unsafe_multi_branch_gc
    print(f"[MAINTAIN] {msg}")

    failed: list[str] = []
    for policy in policies:
        if not spark.catalog.tableExists(policy.table):
            continue
        print(f"[MAINTAIN] Running maintenance on {policy.table}...")
        try:
            for step_name, stmt in build_maintenance_statements(
                policy, cfg, run_gc=run_gc, now_utc=now_utc
            ):
                print(f"  -> {step_name}")
                spark.sql(stmt)
        except Exception as exc:
            print(f"[MAINTAIN] Error on {policy.table}: {exc}")
            failed.append(policy.table)
    return failed


def main() -> None:
    parser = argparse.ArgumentParser(description="Unified Iceberg Z-Order Compaction & Branch-Safe GC")
    parser.add_argument("--dry-run", action="store_true", help="Preview orphan cleanup without deleting")
    args = parser.parse_args()

    load_project_env()
    env = resolve_spark_env()
    env_cfg = get_config(env=env)
    maint_cfg = MaintenanceConfig.from_env(dry_run_override=args.dry_run)

    spark = get_spark_session(env=env, app_name="Iceberg-Unified-Maintenance")
    spark.sparkContext.setLogLevel("WARN")
    try:
        failed = run_maintenance(
            spark, maint_cfg, nessie_uri=env_cfg.nessie_uri, nessie_ref=env_cfg.nessie_ref
        )
        if failed:
            raise RuntimeError(f"Maintenance failed on tables: {', '.join(failed)}")
        print("[MAINTAIN] Compaction, Z-Ordering, manifest rewrites, and GC complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
