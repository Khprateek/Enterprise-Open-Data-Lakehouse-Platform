"""
Live openFDA Drug Shortages & Recalls Poller -> Apache Kafka (`events.drug_disruptions`).

Polls two keyless official US Government JSON endpoints:
  1. https://api.fda.gov/drug/shortages.json     (source_type = SHORTAGE)
  2. https://api.fda.gov/drug/enforcement.json   (source_type = RECALL)

Produces deterministic `event_id` records with Kafka idempotence + LZ4 compression.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import random
import re
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import requests
from confluent_kafka import Producer

PROJECT_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from lakehouse.config import get_config, load_project_env  # noqa: E402

OPENFDA_SHORTAGES_URL = "https://api.fda.gov/drug/shortages.json"
OPENFDA_ENFORCEMENT_URL = "https://api.fda.gov/drug/enforcement.json"
_NDC_PATTERN = re.compile(r"\b(\d{4,5}-\d{3,4}(?:-\d{1,2})?)\b")


def _parse_iso_date(raw_date: str | None) -> str | None:
    """Normalize FDA dates (YYYYMMDD, MM/DD/YYYY, YYYY-MM-DD) into ISO YYYY-MM-DD."""
    if not raw_date:
        return None
    cleaned = raw_date.strip()
    for fmt in ("%Y-%m-%d", "%Y%m%d", "%m/%d/%Y"):
        try:
            return datetime.strptime(cleaned, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def _extract_product_ndc(raw: dict[str, Any]) -> str | None:
    openfda = raw.get("openfda") if isinstance(raw.get("openfda"), dict) else {}
    for key in ("product_ndc", "package_ndc"):
        vals = openfda.get(key)
        if isinstance(vals, list) and vals:
            return str(vals[0]).strip()
    for candidate in (raw.get("package_ndc"), raw.get("product_ndc")):
        if isinstance(candidate, str) and candidate.strip():
            return candidate.strip()
    desc = f"{raw.get('product_description', '')} {raw.get('presentation', '')}"
    match = _NDC_PATTERN.search(desc)
    return match.group(1) if match else None


def _stable_event_id(prefix: str, *parts: str | None) -> str:
    joined = "|".join((p or "").strip().lower() for p in parts)
    digest = hashlib.sha256(f"{prefix}:{joined}".encode("utf-8")).hexdigest()[:20]
    return f"{prefix}_{digest}"


def normalize_shortage_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize an openFDA /drug/shortages record into the `drug_disruptions` contract."""
    ndc = _extract_product_ndc(raw)
    generic = (raw.get("generic_name") or "").strip() or None
    company = (raw.get("company_name") or "UNKNOWN_MANUFACTURER").strip()
    status = (raw.get("status") or "Current").strip()
    event_date = (
        _parse_iso_date(raw.get("initial_posting_date"))
        or _parse_iso_date(raw.get("change_date"))
        or _parse_iso_date(raw.get("update_date"))
        or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    )
    report_date = _parse_iso_date(raw.get("update_date")) or _parse_iso_date(raw.get("change_date"))
    reason = (
        raw.get("shortage_reason")
        or raw.get("reason")
        or raw.get("discontinued_reason")
        or "Supply shortage reported"
    )
    event_id = _stable_event_id(
        "shortage",
        ndc,
        generic,
        company,
        raw.get("presentation"),
        event_date,
    )
    return {
        "event_id": event_id,
        "source_type": "SHORTAGE",
        "product_ndc": ndc,
        "generic_name": generic,
        "recall_number": None,
        "status": status,
        "classification": "Shortage",
        "recalling_firm": company,
        "firm_address": None,
        "firm_city": None,
        "firm_state": None,
        "firm_country": "US",
        "reason_for_disruption": str(reason).strip(),
        "distribution_pattern": "Nationwide",
        "code_info": (raw.get("presentation") or "").strip() or None,
        "event_date": event_date,
        "report_date": report_date or event_date,
    }


def normalize_recall_record(raw: dict[str, Any]) -> dict[str, Any]:
    """Normalize an openFDA /drug/enforcement recall record into the `drug_disruptions` contract."""
    recall_no = (raw.get("recall_number") or "").strip()
    ndc = _extract_product_ndc(raw)
    openfda = raw.get("openfda") if isinstance(raw.get("openfda"), dict) else {}
    generic_list = openfda.get("generic_name") or []
    generic = str(generic_list[0]).strip() if generic_list else None
    firm = (raw.get("recalling_firm") or "UNKNOWN_FIRM").strip()
    event_date = (
        _parse_iso_date(raw.get("recall_initiation_date"))
        or _parse_iso_date(raw.get("report_date"))
        or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    )
    report_date = _parse_iso_date(raw.get("report_date")) or event_date
    event_id = _stable_event_id("recall", recall_no, raw.get("event_id"), ndc, event_date)

    raw_class = (raw.get("classification") or "Not Yet Classified").strip()
    allowed_classes = {"Class I", "Class II", "Class III", "Not Yet Classified"}
    classification = raw_class if raw_class in allowed_classes else "Not Yet Classified"

    return {
        "event_id": event_id,
        "source_type": "RECALL",
        "product_ndc": ndc,
        "generic_name": generic,
        "recall_number": recall_no or None,
        "status": (raw.get("status") or "Ongoing").strip(),
        "classification": classification,
        "recalling_firm": firm,
        "firm_address": (raw.get("address_1") or "").strip() or None,
        "firm_city": (raw.get("city") or "").strip() or None,
        "firm_state": (raw.get("state") or "").strip() or None,
        "firm_country": (raw.get("country") or "").strip() or None,
        "reason_for_disruption": (raw.get("reason_for_recall") or "").strip() or None,
        "distribution_pattern": (raw.get("distribution_pattern") or "").strip() or None,
        "code_info": (raw.get("code_info") or "").strip() or None,
        "event_date": event_date,
        "report_date": report_date,
    }


def _fetch_openfda_results(url: str, limit: int, api_key: str = "") -> list[dict[str, Any]]:
    results: list[dict[str, Any]] = []
    skip = 0
    while len(results) < limit and skip <= 25000:
        batch_limit = min(1000, limit - len(results))
        params: dict[str, Any] = {"limit": batch_limit, "skip": skip}
        if api_key:
            params["api_key"] = api_key
        resp = requests.get(url, params=params, timeout=30)
        resp.raise_for_status()
        batch = resp.json().get("results", [])
        if not batch:
            break
        results.extend(batch)
        skip += len(batch)
        if len(batch) < batch_limit:
            break
    return results[:limit]


def publish_disruptions(
    records: list[dict[str, Any]],
    bootstrap_servers: str,
    topic: str,
    poison_rate: float = 0.0,
) -> tuple[int, int]:
    """Publish normalized disruption records to Kafka with optional poison pills for DLQ verification."""
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "compression.type": "lz4",
            "linger.ms": 5,
            "batch.num.messages": 1000,
        }
    )
    sent_valid = 0
    sent_poison = 0

    for rec in records:
        key = (rec.get("product_ndc") or rec["event_id"]).encode("utf-8")
        if poison_rate > 0 and random.random() < poison_rate:
            poison_payload = random.choice(
                [
                    b"{broken_json_payload",
                    json.dumps({"event_id": rec["event_id"], "source_type": "UNKNOWN_TYPE"}).encode(
                        "utf-8"
                    ),
                    json.dumps(
                        {
                            "event_id": rec["event_id"],
                            "source_type": "RECALL",
                            "status": "Ongoing",
                            "recalling_firm": "Bad Date Corp",
                            "event_date": "not-a-date",
                        }
                    ).encode("utf-8"),
                ]
            )
            producer.produce(topic, key=key, value=poison_payload)
            sent_poison += 1
        else:
            producer.produce(topic, key=key, value=json.dumps(rec).encode("utf-8"))
            sent_valid += 1
        producer.poll(0)

    remaining = producer.flush(timeout=15)
    if remaining > 0:
        raise RuntimeError(f"Kafka flush timed out with {remaining} undelivered disruption messages")
    return sent_valid, sent_poison


def poll_once(limit: int, poison_rate: float, cfg) -> None:
    print(f"[DISRUPTIONS] Polling live openFDA shortages & recalls (limit={limit} each)...")
    shortage_raw = _fetch_openfda_results(OPENFDA_SHORTAGES_URL, limit=limit, api_key=cfg.openfda_api_key)
    recall_raw = _fetch_openfda_results(OPENFDA_ENFORCEMENT_URL, limit=limit, api_key=cfg.openfda_api_key)

    normalized = [normalize_shortage_record(r) for r in shortage_raw] + [
        normalize_recall_record(r) for r in recall_raw
    ]
    valid_cnt, poison_cnt = publish_disruptions(
        records=normalized,
        bootstrap_servers=cfg.kafka_bootstrap_servers,
        topic=cfg.kafka_disruptions_topic,
        poison_rate=poison_rate,
    )
    print(
        f"[DISRUPTIONS] Published {valid_cnt} valid + {poison_cnt} poison events "
        f"-> {cfg.kafka_disruptions_topic} ({cfg.kafka_bootstrap_servers})."
    )


def main() -> int:
    load_project_env()
    cfg = get_config()

    parser = argparse.ArgumentParser(description="Live openFDA Drug Shortages & Recalls -> Kafka Poller")
    parser.add_argument("--limit", type=int, default=200, help="Records per endpoint per poll")
    parser.add_argument("--poison-rate", type=float, default=0.0, help="Optional DLQ poison pill rate (0.0-1.0)")
    parser.add_argument("--continuous", action="store_true", help="Continuously poll on interval")
    parser.add_argument("--interval-sec", type=int, default=300, help="Interval seconds for --continuous")
    args = parser.parse_args()

    try:
        while True:
            poll_once(limit=args.limit, poison_rate=args.poison_rate, cfg=cfg)
            if not args.continuous:
                break
            print(f"[DISRUPTIONS] Sleeping {args.interval_sec}s before next live openFDA poll...")
            time.sleep(args.interval_sec)
    except KeyboardInterrupt:
        print("\n[DISRUPTIONS] Poller stopped gracefully.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
