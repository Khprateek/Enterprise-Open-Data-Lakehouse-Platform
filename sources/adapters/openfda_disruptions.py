"""Adapter 2 (Keyless): openFDA Shortages & Recalls -> Kafka `events.drug_disruptions`."""

from __future__ import annotations

import hashlib
import random
import re
from datetime import datetime, timezone
from typing import Any

from lakehouse.config import LakehouseConfig
from sources.common import KafkaJsonPublisher, build_http_session, load_state, save_state

OPENFDA_SHORTAGES_URL = "https://api.fda.gov/drug/shortages.json"
OPENFDA_ENFORCEMENT_URL = "https://api.fda.gov/drug/enforcement.json"
_NDC_PATTERN = re.compile(r"\b(\d{4,5}-\d{3,4}(?:-\d{1,2})?)\b")


def _parse_iso_date(raw_date: str | None) -> str | None:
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
    return {
        "event_id": _stable_event_id(
            "shortage", ndc, generic, company, raw.get("presentation"), event_date
        ),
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
    raw_class = (raw.get("classification") or "Not Yet Classified").strip()
    allowed_classes = {"Class I", "Class II", "Class III", "Not Yet Classified"}

    return {
        "event_id": _stable_event_id("recall", recall_no, raw.get("event_id"), ndc, event_date),
        "source_type": "RECALL",
        "product_ndc": ndc,
        "generic_name": generic,
        "recall_number": recall_no or None,
        "status": (raw.get("status") or "Ongoing").strip(),
        "classification": raw_class if raw_class in allowed_classes else "Not Yet Classified",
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


def _fetch_openfda(
    url: str,
    limit: int,
    api_key: str = "",
    search_filter: str | None = None,
) -> list[dict[str, Any]]:
    session = build_http_session()
    results: list[dict[str, Any]] = []
    skip = 0
    while len(results) < limit and skip <= 25000:
        batch_limit = min(1000, limit - len(results))
        params: dict[str, Any] = {"limit": batch_limit, "skip": skip}
        if search_filter:
            params["search"] = search_filter
        if api_key:
            params["api_key"] = api_key
        resp = session.get(url, params=params, timeout=30)
        if resp.status_code == 404:
            # openFDA returns 404 when an incremental date filter has 0 new records
            break
        resp.raise_for_status()
        batch = resp.json().get("results", [])
        if not batch:
            break
        results.extend(batch)
        skip += len(batch)
        if len(batch) < batch_limit:
            break
    return results[:limit]


def fetch_and_publish(
    publisher: KafkaJsonPublisher | None,
    cfg: LakehouseConfig,
    limit: int = 200,
    poison_rate: float = 0.0,
    incremental: bool = True,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Poll openFDA shortages & recalls incrementally and publish to `events.drug_disruptions`."""
    state = load_state() if incremental else {}
    last_recall_date = state.get("openfda_recall_last_report_date")
    recall_filter = (
        f"report_date:[{last_recall_date.replace('-', '')}+TO+99991231]"
        if last_recall_date
        else None
    )

    shortage_raw = _fetch_openfda(OPENFDA_SHORTAGES_URL, limit=limit, api_key=cfg.openfda_api_key)
    recall_raw = _fetch_openfda(
        OPENFDA_ENFORCEMENT_URL,
        limit=limit,
        api_key=cfg.openfda_api_key,
        search_filter=recall_filter,
    )

    normalized = [normalize_shortage_record(r) for r in shortage_raw] + [
        normalize_recall_record(r) for r in recall_raw
    ]
    if dry_run or publisher is None:
        return len(normalized), 0

    valid_cnt = 0
    poison_cnt = 0
    max_recall_date = last_recall_date or ""

    for rec in normalized:
        key = rec.get("product_ndc") or rec["event_id"]
        if rec["source_type"] == "RECALL" and rec.get("report_date"):
            max_recall_date = max(max_recall_date, rec["report_date"])

        if poison_rate > 0 and random.random() < poison_rate:
            poison = random.choice(
                [
                    {"corrupt_raw": "{broken_json"},
                    {"event_id": rec["event_id"], "source_type": "UNKNOWN_TYPE"},
                    {
                        "event_id": rec["event_id"],
                        "source_type": "RECALL",
                        "status": "Ongoing",
                        "recalling_firm": "Bad Date Corp",
                        "event_date": "not-a-date",
                    },
                ]
            )
            publisher.publish(poison, key=key, topic=cfg.kafka_disruptions_topic)
            poison_cnt += 1
        else:
            publisher.publish(rec, key=key, topic=cfg.kafka_disruptions_topic)
            valid_cnt += 1

    if incremental and max_recall_date:
        state["openfda_recall_last_report_date"] = max_recall_date
        save_state(state)

    return valid_cnt, poison_cnt
