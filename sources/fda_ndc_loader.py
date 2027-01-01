"""
openFDA NDC Directory -> Apache Kafka (`events.ndc_catalog`).

Streams real active/discontinued drug product records directly from
`https://api.fda.gov/drug/ndc.json` into Kafka with idempotent LZ4 delivery.
Downstream PySpark detects attribute changes via SHA-256 `record_hash` and
maintains SCD Type 2 history in `nessie.silver.dim_drug_products`.
"""

from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from confluent_kafka import Producer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse.config import get_config, load_project_env  # noqa: E402

OPENFDA_NDC_URL = "https://api.fda.gov/drug/ndc.json"


def normalize_ndc_record(raw: dict[str, Any], change_op: str = "UPSERT") -> dict[str, Any] | None:
    """Extract a canonical drug catalog event from a raw openFDA /drug/ndc JSON object."""
    product_ndc = (raw.get("product_ndc") or "").strip()
    generic_name = (raw.get("generic_name") or "").strip()
    labeler_name = (raw.get("labeler_name") or "").strip()
    if not product_ndc or not generic_name or not labeler_name:
        return None

    routes = raw.get("route") or []
    route_str = ", ".join(str(r) for r in routes if r) if isinstance(routes, list) else str(routes)

    ingredients = raw.get("active_ingredients") or []
    ingredients_str = "; ".join(
        f"{item.get('name', '').strip()} ({item.get('strength', '').strip()})"
        for item in ingredients
        if isinstance(item, dict) and item.get("name")
    )

    packaging = raw.get("packaging") or []
    pkg_ndcs = ",".join(
        str(p.get("package_ndc", "")).strip()
        for p in packaging
        if isinstance(p, dict) and p.get("package_ndc")
    )

    return {
        "product_ndc": product_ndc,
        "generic_name": generic_name,
        "brand_name": (raw.get("brand_name") or "").strip() or None,
        "labeler_name": labeler_name,
        "dosage_form": (raw.get("dosage_form") or "").strip() or None,
        "route": route_str or None,
        "product_type": (raw.get("product_type") or "").strip() or None,
        "marketing_category": (raw.get("marketing_category") or "").strip() or None,
        "marketing_start_date": (raw.get("marketing_start_date") or "").strip() or None,
        "marketing_end_date": (raw.get("marketing_end_date") or "").strip() or None,
        "active_ingredients": ingredients_str or None,
        "packaging_ndcs": pkg_ndcs or None,
        "application_number": (raw.get("application_number") or "").strip() or None,
        "finished": bool(raw.get("finished", True)),
        "change_op": change_op,
        "event_ts": datetime.now(timezone.utc).isoformat(),
    }


def fetch_ndc_products(limit: int = 500, api_key: str = "") -> list[dict[str, Any]]:
    """Paginate through openFDA /drug/ndc.json up to `limit` clean normalized records."""
    records: list[dict[str, Any]] = []
    seen_ndcs: set[str] = set()
    page_size = min(1000, max(1, limit))
    skip = 0

    while len(records) < limit and skip <= 25000:
        params: dict[str, Any] = {"limit": min(page_size, limit - len(records)), "skip": skip}
        if api_key:
            params["api_key"] = api_key
        resp = requests.get(OPENFDA_NDC_URL, params=params, timeout=30)
        resp.raise_for_status()
        batch = resp.json().get("results", [])
        if not batch:
            break
        for item in batch:
            row = normalize_ndc_record(item)
            if row and row["product_ndc"] not in seen_ndcs:
                seen_ndcs.add(row["product_ndc"])
                records.append(row)
        skip += len(batch)
        if len(batch) < params["limit"]:
            break

    return records[:limit]


def publish_ndc_events(records: list[dict[str, Any]], bootstrap_servers: str, topic: str) -> int:
    """Publish normalized NDC catalog events directly into Kafka with idempotence + LZ4."""
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 5,
            "batch.num.messages": 1000,
        }
    )
    for row in records:
        producer.produce(
            topic,
            key=row["product_ndc"].encode("utf-8"),
            value=json.dumps(row).encode("utf-8"),
        )
        producer.poll(0)

    remaining = producer.flush(timeout=15)
    if remaining > 0:
        raise RuntimeError(f"Kafka flush timed out with {remaining} undelivered NDC events")
    return len(records)


def main() -> int:
    load_project_env()
    cfg = get_config()

    parser = argparse.ArgumentParser(description="Fetch live openFDA NDC catalog -> Kafka")
    parser.add_argument("--limit", type=int, default=500, help="Number of real NDC products to load")
    parser.add_argument(
        "--simulate-updates",
        type=int,
        default=0,
        help="Emit N realistic catalog revisions after initial load to exercise SCD Type 2",
    )
    parser.add_argument("--dry-run", action="store_true", help="Print sample JSON without publishing")
    args = parser.parse_args()

    print(f"[NDC] Fetching up to {args.limit} real drug products from {OPENFDA_NDC_URL}...")
    records = fetch_ndc_products(limit=args.limit, api_key=cfg.openfda_api_key)
    print(f"[NDC] Normalized {len(records)} real openFDA NDC products.")

    if args.dry_run:
        print(json.dumps(records[:2], indent=2))
        return 0

    sent = publish_ndc_events(records, cfg.kafka_bootstrap_servers, cfg.kafka_ndc_topic)
    print(f"[NDC] Published {sent} catalog events -> {cfg.kafka_ndc_topic} ({cfg.kafka_bootstrap_servers}).")

    if args.simulate_updates > 0 and records:
        now_iso = datetime.now(timezone.utc).isoformat()
        sample = records[: min(args.simulate_updates, len(records))]
        mutated = [
            {
                **row,
                "marketing_end_date": row["marketing_end_date"] or "20271231",
                "marketing_category": f"{row['marketing_category'] or 'NDA'} [REV]",
                "event_ts": now_iso,
            }
            for row in sample
        ]
        sent_upd = publish_ndc_events(mutated, cfg.kafka_bootstrap_servers, cfg.kafka_ndc_topic)
        print(f"[NDC] Published {sent_upd} catalog revision events for SCD Type 2 versioning.")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
