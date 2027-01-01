"""Adapter 4 (Keyless): CMS Medicaid NADAC Wholesale Drug Pricing -> Kafka `events.nadac_pricing`.

Discovers the latest NADAC dataset dynamically via the official Medicaid DKAN metastore API
(`https://data.medicaid.gov/api/1/metastore/schemas/dataset/items`) and streams weekly NDC prices.
"""

from __future__ import annotations

import csv
from datetime import datetime
from typing import Any

from lakehouse.config import LakehouseConfig
from sources.common import KafkaJsonPublisher, build_http_session, load_state, save_state

MEDICAID_DATASETS_API = "https://data.medicaid.gov/api/1/metastore/schemas/dataset/items"


def _parse_date(raw: str | None) -> str | None:
    if not raw:
        return None
    cleaned = raw.strip()
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%Y%m%d"):
        try:
            return datetime.strptime(cleaned, fmt).strftime("%Y-%m-%d")
        except ValueError:
            continue
    return None


def normalize_nadac_record(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Normalize a CMS NADAC row (handles both DKAN JSON keys and CSV column headers)."""
    lowered = {k.strip().lower().replace(" ", "_"): v for k, v in raw.items() if k}
    ndc = str(lowered.get("ndc") or "").strip()
    eff_date = _parse_date(lowered.get("effective_date"))
    raw_price = lowered.get("nadac_per_unit")
    if raw_price in (None, ""):
        raw_price = lowered.get("new_nadac_per_unit")
    if not ndc or not eff_date or raw_price in (None, ""):
        return None
    try:
        price = float(raw_price)
    except (TypeError, ValueError):
        return None

    return {
        "ndc": ndc,
        "ndc_description": str(lowered.get("ndc_description") or "").strip() or None,
        "nadac_per_unit": price,
        "effective_date": eff_date,
        "pricing_unit": str(lowered.get("pricing_unit") or "").strip() or None,
        "pharmacy_type_indicator": str(lowered.get("pharmacy_type_indicator") or "").strip() or None,
        "otc": str(lowered.get("otc") or "").strip() or None,
        "classification_for_rate_setting": (
            str(lowered.get("classification_for_rate_setting") or "").strip() or None
        ),
    }


def discover_latest_nadac_csv_url(session) -> str | None:
    """Find the newest NADAC CSV download URL from Medicaid's public DKAN metastore."""
    resp = session.get(MEDICAID_DATASETS_API, timeout=30)
    resp.raise_for_status()
    candidates = [
        item
        for item in resp.json()
        if isinstance(item, dict) and "nadac" in str(item.get("title", "")).lower()
    ]
    candidates.sort(key=lambda d: str(d.get("title", "")), reverse=True)
    for item in candidates:
        for dist in item.get("distribution") or []:
            dl_url = str(dist.get("downloadURL") or "").strip()
            if dl_url.lower().endswith(".csv"):
                return dl_url
    return None


def fetch_and_publish(
    publisher: KafkaJsonPublisher | None,
    cfg: LakehouseConfig,
    limit: int = 1000,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Stream CMS Medicaid NADAC weekly pricing CSV directly over HTTP into `events.nadac_pricing`."""
    session = build_http_session()
    csv_url = discover_latest_nadac_csv_url(session)
    if not csv_url:
        return 0, 0

    state = load_state()
    sent = 0
    skipped = 0
    max_eff_date = state.get("cms_nadac_last_effective_date", "")

    with session.get(csv_url, stream=True, timeout=60) as resp:
        resp.raise_for_status()
        lines = (
            line.decode("utf-8", errors="replace") if isinstance(line, bytes) else line
            for line in resp.iter_lines()
            if line
        )
        reader = csv.DictReader(lines)
        for row in reader:
            if sent >= limit:
                break
            normalized = normalize_nadac_record(row)
            if not normalized:
                skipped += 1
                continue
            max_eff_date = max(max_eff_date, normalized["effective_date"])
            if not dry_run and publisher is not None:
                publisher.publish(normalized, key=normalized["ndc"], topic=cfg.kafka_nadac_topic)
            sent += 1

    if not dry_run and publisher is not None and max_eff_date:
        state["cms_nadac_last_effective_date"] = max_eff_date
        save_state(state)
    return sent, skipped
