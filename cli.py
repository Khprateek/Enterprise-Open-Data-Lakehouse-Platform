"""
Single cross-platform CLI entrypoint for the Enterprise Open Data Lakehouse Platform.

Usage:
    python cli.py up                     # Start the 5 locked minimal containers
    python cli.py down [-v]              # Stop services (optional -v to wipe volumes)
    python cli.py status                 # Show container health
    python cli.py ingest                 # Stream live US Gov sources -> Kafka (all|ndc|disruptions|faers|nadac|rxnorm)
    python cli.py bronze                 # Unified Spark Streaming: 5 Kafka topics -> Bronze (S3A WAL)
    python cli.py silver [--only ...]    # Unified Silver (5 tables: SCD2, DLQ, PII Vault, WAP)
    python cli.py replay-dlq             # Replay recovered rows from quarantine.dlq_events -> Silver
    python cli.py gold [--only ...]      # Unified Gold (4 marts: Disruptions, Safety, Pricing, Substitutes)
    python cli.py gdpr-erase             # GDPR Article 17 crypto-shredding & Silver redaction
    python cli.py maintain [--dry-run]   # Unified Z-Order compaction + branch-safe GC
    python cli.py query [ns.table]       # Run sub-second embedded DuckDB SQL (0 containers)
    python cli.py lint                   # Run Ruff linter
    python cli.py test                   # Run unit + local PySpark JVM test suite
"""

from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
COMPOSE_FILE = PROJECT_ROOT / "infra" / "docker-compose.yml"
SPARK_CONTAINER = "lakehouse-spark"


def _run(cmd: list[str], env: dict[str, str] | None = None) -> int:
    print(f"$ {' '.join(cmd)}", flush=True)
    return subprocess.run(cmd, cwd=str(PROJECT_ROOT), env=env).returncode


def _docker_compose(*args: str) -> int:
    return _run(["docker", "compose", "-f", str(COMPOSE_FILE), *args])


def _spark_submit(job_rel_path: str, driver_memory: str = "2g", extra_args: list[str] | None = None) -> int:
    docker_flags = ["-it"] if sys.stdin.isatty() and sys.stdout.isatty() else []
    cmd = [
        "docker",
        "exec",
        *docker_flags,
        SPARK_CONTAINER,
        "/opt/spark/bin/spark-submit",
        "--master",
        "local[4]",
        "--driver-memory",
        driver_memory,
        f"/opt/lakehouse/{job_rel_path}",
        *(extra_args or []),
    ]
    return _run(cmd)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="cli.py",
        description="Enterprise Open Data Lakehouse Platform — Locked Minimal CLI",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    sub.add_parser("up", help="Start the 5 locked minimal Lakehouse containers")
    p_down = sub.add_parser("down", help="Stop Docker containers")
    p_down.add_argument("-v", "--volumes", action="store_true", help="Also remove named volumes")
    sub.add_parser("status", help="Show container status and health")
    p_logs = sub.add_parser("logs", help="Follow logs for a service")
    p_logs.add_argument("service", nargs="?", default="", help="Optional service name")

    p_ingest = sub.add_parser("ingest", help="Run unified US Gov -> Kafka ingestion adapters")
    p_ingest.add_argument(
        "--source",
        choices=["all", "ndc", "disruptions", "faers", "nadac", "rxnorm"],
        default="all",
        help="Adapter(s) to run (default: all)",
    )
    p_ingest.add_argument("--scale", choices=["dev", "big"], default="dev", help="Scale preset")
    p_ingest.add_argument("--poison-rate", type=float, default=0.0, help="Optional DLQ poison rate")
    p_ingest.add_argument("--dry-run", action="store_true", help="Fetch and normalize without Kafka")

    sub.add_parser("bronze", help="Unified Spark Streaming: all Kafka topics -> Iceberg Bronze (S3A WAL)")
    p_silver = sub.add_parser(
        "silver",
        help="Unified Silver curation (Products, Disruptions, FAERS, NADAC Pricing, RxNorm + WAP)",
    )
    p_silver.add_argument(
        "--only",
        choices=["all", "products", "disruptions", "faers", "pricing", "rxnorm"],
        default="all",
        help="Run all Silver jobs or a single pipeline (default: all)",
    )
    p_silver.add_argument(
        "--force",
        action="store_true",
        help="Ignore watermarks and backfill selected Silver tables from Bronze",
    )
    sub.add_parser("replay-dlq", help="Replay recovered records from quarantine.dlq_events into Silver")
    p_gold = sub.add_parser(
        "gold",
        help="Unified Gold serving marts (Disruptions, Safety, Pricing Impact, Substitutes + WAP)",
    )
    p_gold.add_argument(
        "--only",
        choices=["all", "disruptions", "safety", "pricing", "substitutes"],
        default="all",
        help="Run all Gold marts or a single mart (default: all)",
    )
    p_gold.add_argument(
        "--force",
        action="store_true",
        help="Ignore watermarks and recompute selected Gold marts",
    )
    p_gdpr = sub.add_parser("gdpr-erase", help="GDPR Article 17 crypto-shredding and Silver redaction")
    gdpr_group = p_gdpr.add_mutually_exclusive_group(required=True)
    gdpr_group.add_argument("--token", help="Explicit PII token ID (tok_...)")
    gdpr_group.add_argument("--raw-value", help="Raw PII value to tokenize and erase")
    p_maint = sub.add_parser("maintain", help="Unified Iceberg Z-Order compaction + branch-safe GC")
    p_maint.add_argument("--dry-run", action="store_true", help="Preview orphan cleanup without deleting")
    p_query = sub.add_parser("query", help="Run sub-second embedded DuckDB SQL against an Iceberg table")
    p_query.add_argument("table", nargs="?", default="gold.mart_disruption_command_center", help="namespace.table")
    p_query.add_argument("--sql", default="SELECT * FROM tbl LIMIT 20", help="DuckDB SQL using `tbl` alias")
    sub.add_parser("lint", help="Run Ruff linter")
    sub.add_parser("test", help="Run unit and local PySpark JVM test suite")

    args = parser.parse_args(argv)

    if args.command == "up":
        return _docker_compose("up", "-d", "--build")
    if args.command == "down":
        return _docker_compose("down", *(["-v"] if args.volumes else []))
    if args.command == "status":
        return _docker_compose("ps")
    if args.command == "logs":
        return _docker_compose("logs", "-f", *([args.service] if args.service else []))
    if args.command == "ingest":
        cmd = [
            sys.executable,
            "sources/ingest.py",
            "--source",
            args.source,
            "--scale",
            args.scale,
            "--poison-rate",
            str(args.poison_rate),
        ]
        if args.dry_run:
            cmd.append("--dry-run")
        return _run(cmd)
    if args.command == "bronze":
        return _spark_submit("jobs/bronze/stream_to_bronze.py", driver_memory="2g")
    if args.command == "silver":
        extra = ["--only", args.only] + (["--force"] if args.force else [])
        return _spark_submit(
            "jobs/silver/run_all_silver.py",
            driver_memory="2g",
            extra_args=extra,
        )
    if args.command == "replay-dlq":
        return _spark_submit("jobs/silver/replay_dlq.py", driver_memory="1g")
    if args.command == "gold":
        extra = ["--only", args.only] + (["--force"] if args.force else [])
        return _spark_submit(
            "jobs/gold/run_all_gold.py",
            driver_memory="2g",
            extra_args=extra,
        )
    if args.command == "gdpr-erase":
        extra = ["--token", args.token] if args.token else ["--raw-value", args.raw_value]
        return _spark_submit("jobs/maintenance/run_gdpr_erasure.py", driver_memory="1g", extra_args=extra)
    if args.command == "maintain":
        extra = ["--dry-run"] if args.dry_run else []
        return _spark_submit("jobs/maintenance/maintain_lakehouse.py", driver_memory="1g", extra_args=extra)
    if args.command == "query":
        sys.path.insert(0, str(PROJECT_ROOT / "src"))
        from lakehouse.config import load_project_env
        from lakehouse.query import query_iceberg_table

        load_project_env()
        ns, tbl = args.table.split(".", 1)
        cols, rows = query_iceberg_table(ns, tbl, sql_template=args.sql)
        print(" | ".join(cols))
        print("-" * max(20, len(" | ".join(cols))))
        for r in rows:
            print(" | ".join(str(v) for v in r))
        return 0
    if args.command == "lint":
        return _run([sys.executable, "-m", "ruff", "check", "."])
    if args.command == "test":
        env = dict(os.environ, RUN_LOCAL_SPARK_TESTS="1")
        return _run([sys.executable, "-m", "pytest", "-v", "tests/"], env=env)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
