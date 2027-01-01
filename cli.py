"""
Single cross-platform CLI entrypoint for the Enterprise Open Data Lakehouse Platform.

Usage:
    python cli.py up                     # Start the 5 locked minimal containers
    python cli.py down [-v]              # Stop services (optional -v to wipe volumes)
    python cli.py status                 # Show container health
    python cli.py load-ndc [--limit 500] # Stream live openFDA NDC catalog -> Kafka
    python cli.py poll-disruptions       # Poll live openFDA Shortages + Recalls -> Kafka
    python cli.py bronze                 # Unified Spark Streaming: Kafka -> Bronze (S3A WAL)
    python cli.py silver                 # Run Silver SCD2 Products + Disruptions (DLQ + PII + WAP)
    python cli.py replay-dlq             # Replay recovered rows from quarantine.dlq_events -> Silver
    python cli.py gold                   # Build Gold Disruption Command Center (Nessie WAP)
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

    p_ndc = sub.add_parser("load-ndc", help="Fetch live openFDA NDC catalog -> Kafka `events.ndc_catalog`")
    p_ndc.add_argument("--limit", type=int, default=500, help="Number of NDC products to fetch")
    p_ndc.add_argument("--simulate-updates", type=int, default=25, help="Emit N catalog revisions to verify SCD2")

    p_poll = sub.add_parser("poll-disruptions", help="Poll live openFDA Shortages + Recalls -> Kafka")
    p_poll.add_argument("--limit", type=int, default=200, help="Records per endpoint per poll")
    p_poll.add_argument("--poison-rate", type=float, default=0.0, help="Optional DLQ poison pill rate (0.0-1.0)")
    p_poll.add_argument("--continuous", action="store_true", help="Continuously poll on an interval")
    p_poll.add_argument("--interval-sec", type=int, default=300, help="Poll interval seconds")

    sub.add_parser("bronze", help="Unified Spark Streaming: all Kafka topics -> Iceberg Bronze (S3A WAL)")
    sub.add_parser("silver", help="Run Silver SCD2 Products + Disruptions (DLQ + PII Vault + Nessie WAP)")
    sub.add_parser("replay-dlq", help="Replay recovered records from quarantine.dlq_events into Silver")
    sub.add_parser("gold", help="Build Gold Disruption Command Center (Nessie WAP)")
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
    if args.command == "load-ndc":
        return _run(
            [
                sys.executable,
                "sources/fda_ndc_loader.py",
                "--limit",
                str(args.limit),
                "--simulate-updates",
                str(args.simulate_updates),
            ]
        )
    if args.command == "poll-disruptions":
        cmd = [
            sys.executable,
            "sources/fda_disruptions_poller.py",
            "--limit",
            str(args.limit),
            "--poison-rate",
            str(args.poison_rate),
        ]
        if args.continuous:
            cmd.extend(["--continuous", "--interval-sec", str(args.interval_sec)])
        return _run(cmd)
    if args.command == "bronze":
        return _spark_submit("jobs/bronze/stream_to_bronze.py", driver_memory="2g")
    if args.command == "silver":
        rc = _spark_submit("jobs/silver/build_scd2_products.py", driver_memory="1g")
        if rc != 0:
            return rc
        return _spark_submit("jobs/silver/refine_disruptions.py", driver_memory="1g")
    if args.command == "replay-dlq":
        return _spark_submit("jobs/silver/replay_dlq.py", driver_memory="1g")
    if args.command == "gold":
        return _spark_submit("jobs/gold/build_disruption_marts.py", driver_memory="1g")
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
