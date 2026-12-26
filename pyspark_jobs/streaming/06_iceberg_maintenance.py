import json
import os
import sys
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path

_JOB_ROOT = Path(__file__).resolve().parent.parent
if str(_JOB_ROOT) not in sys.path:
    sys.path.insert(0, str(_JOB_ROOT))

from utils.pyspark_env_config import (  # noqa: E402
    get_lakehouse_config,
    load_project_env,
    resolve_spark_env,
)
from utils.spark_session import get_spark_session  # noqa: E402

MAINTENANCE_TABLES = [
    "nessie.inventory.raw_events",
    "nessie.sales.raw_events",
    "nessie.inventory.structured_events",
    "nessie.sales.structured_events",
    "nessie.inventory.dlq_events",
    "nessie.sales.dlq_events",
    "nessie.marts.fact_sales_summary",
    "nessie.marts.fact_inventory_health",
    "nessie.marts._pipeline_watermarks",
]


@dataclass(frozen=True)
class MaintenanceConfig:
    """Configuration for Iceberg snapshot expiration, orphan cleanup, and compaction."""

    snapshot_retention_hours: int = 24
    snapshot_retain_last: int = 10
    orphan_retention_hours: int = 72
    compaction_target_file_size_bytes: int = 134_217_728
    compaction_min_input_files: int = 2
    dry_run: bool = False
    allow_unsafe_multi_branch_gc: bool = False

    @classmethod
    def from_env(cls) -> "MaintenanceConfig":
        snapshot_hours = int(os.getenv("SNAPSHOT_RETENTION_HOURS", "24"))
        retain_last = int(os.getenv("SNAPSHOT_RETAIN_LAST", "10"))
        orphan_hours = int(os.getenv("ORPHAN_RETENTION_HOURS", "72"))
        target_bytes = int(os.getenv("COMPACTION_TARGET_FILE_SIZE_BYTES", "134217728"))
        min_files = int(os.getenv("COMPACTION_MIN_INPUT_FILES", "2"))
        dry_run = os.getenv("ICEBERG_GC_DRY_RUN", "false").lower() in {"1", "true", "yes"}
        allow_unsafe = os.getenv("NESSIE_ALLOW_UNSAFE_GC", "false").lower() in {"1", "true", "yes"}

        if snapshot_hours < 1:
            raise ValueError("SNAPSHOT_RETENTION_HOURS must be >= 1")
        if retain_last < 1:
            raise ValueError("SNAPSHOT_RETAIN_LAST must be >= 1")
        if orphan_hours < 24:
            raise ValueError(
                "ORPHAN_RETENTION_HOURS must be >= 24 (72h recommended) to protect active writes"
            )

        return cls(
            snapshot_retention_hours=snapshot_hours,
            snapshot_retain_last=retain_last,
            orphan_retention_hours=orphan_hours,
            compaction_target_file_size_bytes=target_bytes,
            compaction_min_input_files=min_files,
            dry_run=dry_run,
            allow_unsafe_multi_branch_gc=allow_unsafe,
        )


def check_nessie_single_branch_safe(
    nessie_uri: str, expected_ref: str = "main", timeout_sec: int = 5
) -> tuple[bool, list[str], str]:
    """
    Verify that only the expected branch exists in Nessie before running Iceberg table GC.
    Single-branch Iceberg expire_snapshots / remove_orphan_files can corrupt other branches/tags.
    """
    trees_url = f"{nessie_uri.rstrip('/')}/trees"
    req = urllib.request.Request(trees_url, headers={"User-Agent": "Iceberg-Maintenance-GC-Guard"})
    try:
        with urllib.request.urlopen(req, timeout=timeout_sec) as resp:
            payload = json.loads(resp.read().decode("utf-8"))
        refs = [r.get("name") for r in payload.get("references", []) if r.get("name")]
        if not refs:
            return False, [], "Nessie /trees returned no references; blocking GC as a precaution."
        extra_refs = [r for r in refs if r != expected_ref]
        if extra_refs:
            return (
                False,
                refs,
                f"Additional Nessie refs detected ({', '.join(extra_refs)}); "
                "skipping table-level GC to prevent cross-branch data loss.",
            )
        return True, refs, f"Verified single active Nessie ref ({expected_ref})."
    except Exception as exc:
        return False, [], f"Unable to verify Nessie branches at {trees_url}: {exc}"


def _format_spark_ts(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")


def build_maintenance_statements(
    table: str,
    cfg: MaintenanceConfig,
    now_utc: datetime | None = None,
    run_gc: bool = True,
) -> list[tuple[str, str]]:
    """
    Build ordered Iceberg maintenance SQL statements for a table:
      1. expire_snapshots (when run_gc=True)
      2. remove_orphan_files with safety buffer (when run_gc=True)
      3. rewrite_data_files (bin-pack compaction)
      4. rewrite_manifests
    """
    now = now_utc or datetime.now(timezone.utc)
    statements: list[tuple[str, str]] = []

    if run_gc:
        expire_ts = _format_spark_ts(now - timedelta(hours=cfg.snapshot_retention_hours))
        orphan_ts = _format_spark_ts(now - timedelta(hours=cfg.orphan_retention_hours))
        dry_run_sql = "true" if cfg.dry_run else "false"

        if not cfg.dry_run:
            statements.append(
                (
                    "expire_snapshots",
                    f"CALL nessie.system.expire_snapshots("
                    f"table => '{table}', "
                    f"older_than => TIMESTAMP '{expire_ts}', "
                    f"retain_last => {cfg.snapshot_retain_last})",
                )
            )
        statements.append(
            (
                "remove_orphan_files",
                f"CALL nessie.system.remove_orphan_files("
                f"table => '{table}', "
                f"older_than => TIMESTAMP '{orphan_ts}', "
                f"dry_run => {dry_run_sql})",
            )
        )

    statements.append(
        (
            "rewrite_data_files",
            f"CALL nessie.system.rewrite_data_files("
            f"table => '{table}', "
            f"options => map("
            f"'target-file-size-bytes', '{cfg.compaction_target_file_size_bytes}', "
            f"'min-input-files', '{cfg.compaction_min_input_files}', "
            f"'partial-progress.enabled', 'true'"
            f"))",
        )
    )
    statements.append(
        (
            "rewrite_manifests",
            f"CALL nessie.system.rewrite_manifests(table => '{table}')",
        )
    )
    return statements


def ensure_table_gc_properties(spark, table: str, cfg: MaintenanceConfig) -> None:
    """Ensure Iceberg GC and snapshot retention table properties are explicitly configured."""
    max_age_ms = str(cfg.snapshot_retention_hours * 3_600_000)
    retain_last = str(cfg.snapshot_retain_last)
    expected = {
        "gc.enabled": "true",
        "history.expire.max-snapshot-age-ms": max_age_ms,
        "history.expire.min-snapshots-to-keep": retain_last,
    }
    rows = spark.sql(f"SHOW TBLPROPERTIES {table}").collect()
    current = {str(r["key"]): str(r["value"]) for r in rows}
    if all(current.get(k, "").lower() == v.lower() for k, v in expected.items()):
        return

    print(f"  -> Configuring gc.enabled and retention properties on {table}...")
    spark.sql(
        f"ALTER TABLE {table} SET TBLPROPERTIES ("
        f"'gc.enabled' = 'true', "
        f"'history.expire.max-snapshot-age-ms' = '{max_age_ms}', "
        f"'history.expire.min-snapshots-to-keep' = '{retain_last}'"
        f")"
    )


def run_maintenance(
    spark,
    cfg: MaintenanceConfig,
    nessie_uri: str,
    nessie_ref: str = "main",
    tables: list[str] | None = None,
    now_utc: datetime | None = None,
) -> list[str]:
    """Execute guarded Iceberg maintenance across all registered Lakehouse tables."""
    target_tables = tables or MAINTENANCE_TABLES
    gc_safe, _, guard_msg = check_nessie_single_branch_safe(nessie_uri, expected_ref=nessie_ref)
    run_gc = gc_safe or cfg.allow_unsafe_multi_branch_gc
    if not gc_safe:
        prefix = "⚠️ [GC OVERRIDE]" if run_gc else "⚠️ [GC GUARD]"
        print(f"{prefix} {guard_msg}")
    else:
        print(f"🔒 [GC GUARD] {guard_msg}")

    failed_tables: list[str] = []
    for table in target_tables:
        if not spark.catalog.tableExists(table):
            print(f"⏭️ Skipping {table} (table does not exist yet).")
            continue

        print(f"🔄 Running maintenance for {table}...")
        try:
            if run_gc and not cfg.dry_run:
                ensure_table_gc_properties(spark, table, cfg)

            statements = build_maintenance_statements(
                table=table,
                cfg=cfg,
                now_utc=now_utc,
                run_gc=run_gc,
            )
            if run_gc and cfg.dry_run:
                print("  -> [DRY RUN] Skipping expire_snapshots; running remove_orphan_files dry_run.")

            for step_name, sql_stmt in statements:
                print(f"  -> Executing {step_name}...")
                spark.sql(sql_stmt)

            print(f"✅ Maintenance complete for {table}.")
        except Exception as exc:
            print(f"❌ Error during maintenance for {table}: {exc}")
            failed_tables.append(table)

    return failed_tables


def main() -> None:
    print("🚀 Starting Iceberg Maintenance Job...")
    load_project_env()
    env = resolve_spark_env()
    env_cfg = get_lakehouse_config(env=env)
    maint_cfg = MaintenanceConfig.from_env()
    spark = get_spark_session(env=env, app_name="Iceberg-Maintenance-Job")

    try:
        spark.sparkContext.setLogLevel("WARN")
        print("✅ Spark Session Created. Iceberg Nessie Catalog Initialized.")
        failed_tables = run_maintenance(
            spark=spark,
            cfg=maint_cfg,
            nessie_uri=env_cfg.nessie_uri,
            nessie_ref=env_cfg.nessie_ref,
        )
        if failed_tables:
            raise RuntimeError(f"Maintenance failed for tables: {', '.join(failed_tables)}")
        print("🎉 All maintenance operations completed.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
