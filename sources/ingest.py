"""
Unified Ingestion Runner (`sources/ingest.py`).

Drives all 5 keyless US Government data adapters into Kafka using one shared
HTTP retry session and one shared idempotent LZ4 `KafkaJsonPublisher`.

Usage:
    python sources/ingest.py --source all --scale dev
    python sources/ingest.py --source faers --scale big
    python sources/ingest.py --source disruptions --poison-rate 0.05
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))
if str(PROJECT_ROOT / "src") not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse.config import LakehouseConfig, get_config, load_project_env  # noqa: E402
from sources.adapters import (  # noqa: E402
    ingest_disruptions,
    ingest_faers,
    ingest_nadac,
    ingest_ndc,
    ingest_rxnorm,
)
from sources.common import KafkaJsonPublisher  # noqa: E402

SCALE_PRESETS: dict[str, dict[str, dict[str, Any]]] = {
    "dev": {
        "ndc": {"limit": 300, "simulate_updates": 20},
        "disruptions": {"limit": 150},
        "faers": {"limit": 1000, "max_partitions": 1},
        "nadac": {"limit": 1000},
        "rxnorm": {"limit": 30},
    },
    "big": {
        "ndc": {"limit": 10000, "simulate_updates": 100},
        "disruptions": {"limit": 2000},
        "faers": {"limit": 500_000, "max_partitions": 4},
        "nadac": {"limit": 250_000},
        "rxnorm": {"limit": 250},
    },
}

SOURCES: dict[str, Callable[..., tuple[int, int]]] = {
    "ndc": ingest_ndc,
    "disruptions": ingest_disruptions,
    "faers": ingest_faers,
    "nadac": ingest_nadac,
    "rxnorm": ingest_rxnorm,
}


def run_ingestion(
    source: str,
    scale: str,
    cfg: LakehouseConfig,
    poison_rate: float = 0.0,
    dry_run: bool = False,
) -> dict[str, tuple[int, int]]:
    targets = list(SOURCES.keys()) if source == "all" else [source]
    publisher = None if dry_run else KafkaJsonPublisher(cfg.kafka_bootstrap_servers)
    results: dict[str, tuple[int, int]] = {}

    try:
        for name in targets:
            fn = SOURCES[name]
            kwargs: dict[str, Any] = dict(SCALE_PRESETS[scale][name])
            kwargs["dry_run"] = dry_run
            if name == "disruptions":
                kwargs["poison_rate"] = poison_rate

            print(f"[INGEST:{name.upper()}] Running (scale={scale}, dry_run={dry_run})...")
            sent, extra = fn(publisher, cfg, **kwargs)
            results[name] = (sent, extra)
            print(f"[INGEST:{name.upper()}] Done -> processed={sent}, secondary={extra}")
    finally:
        if publisher is not None:
            publisher.flush()

    return results


def main(argv: list[str] | None = None) -> int:
    load_project_env()
    cfg = get_config()

    parser = argparse.ArgumentParser(description="Unified US Gov Data -> Kafka Ingestion Runner")
    parser.add_argument(
        "--source",
        choices=["all", *SOURCES.keys()],
        default="all",
        help="Which adapter(s) to run (default: all)",
    )
    parser.add_argument(
        "--scale",
        choices=["dev", "big"],
        default="dev",
        help="Ingestion scale preset: dev (fast) or big (multi-million-row FAERS/NADAC)",
    )
    parser.add_argument(
        "--poison-rate",
        type=float,
        default=0.0,
        help="Optional DLQ poison-pill fraction for disruptions (0.0-1.0)",
    )
    parser.add_argument("--dry-run", action="store_true", help="Fetch and normalize without Kafka")
    args = parser.parse_args(argv)

    run_ingestion(
        source=args.source,
        scale=args.scale,
        cfg=cfg,
        poison_rate=args.poison_rate,
        dry_run=args.dry_run,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
