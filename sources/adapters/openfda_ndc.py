"""Adapter 1 (Keyless): openFDA NDC Directory -> Kafka `events.ndc_catalog`."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from lakehouse.config import LakehouseConfig
from sources.common import KafkaJsonPublisher, build_http_session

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
    session = build_http_session()
    records: list[dict[str, Any]] = []
    seen_ndcs: set[str] = set()
    page_size = min(1000, max(1, limit))
    skip = 0

    while len(records) < limit and skip <= 25000:
        params: dict[str, Any] = {"limit": min(page_size, limit - len(records)), "skip": skip}
        if api_key:
            params["api_key"] = api_key
        resp = session.get(OPENFDA_NDC_URL, params=params, timeout=30)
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


def fetch_and_publish(
    publisher: KafkaJsonPublisher | None,
    cfg: LakehouseConfig,
    limit: int = 500,
    simulate_updates: int = 25,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Fetch openFDA NDC products and publish directly to `events.ndc_catalog`."""
    records = fetch_ndc_products(limit=limit, api_key=cfg.openfda_api_key)
    if dry_run or publisher is None:
        return len(records), 0

    for row in records:
        publisher.publish(row, key=row["product_ndc"], topic=cfg.kafka_ndc_topic)

    sent = len(records)
    if simulate_updates > 0 and records:
        now_iso = datetime.now(timezone.utc).isoformat()
        for row in records[: min(simulate_updates, len(records))]:
            mutated = {
                **row,
                "marketing_end_date": row["marketing_end_date"] or "20271231",
                "marketing_category": f"{row['marketing_category'] or 'NDA'} [REV]",
                "event_ts": now_iso,
            }
            publisher.publish(mutated, key=mutated["product_ndc"], topic=cfg.kafka_ndc_topic)
            sent += 1

    return sent, 0
