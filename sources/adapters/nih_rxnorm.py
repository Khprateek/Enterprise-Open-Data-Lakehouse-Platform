"""Adapter 5 (Keyless): NIH / NLM RxNorm NDC -> RxCUI -> Clinical Equivalents -> Kafka `events.rxnorm_map`."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

from lakehouse.config import LakehouseConfig
from sources.adapters.openfda_ndc import fetch_ndc_products
from sources.common import KafkaJsonPublisher, build_http_session

RXNORM_NDC_STATUS_URL = "https://rxnav.nlm.nih.gov/REST/ndcstatus.json"
RXNORM_RXCUI_NDCS_URL = "https://rxnav.nlm.nih.gov/REST/rxcui/{rxcui}/ndcs.json"


def resolve_rxnorm_mapping(session, ndc: str) -> dict[str, Any] | None:
    """Resolve an NDC to its RxNorm RxCUI and list of clinically equivalent NDCs."""
    status_resp = session.get(RXNORM_NDC_STATUS_URL, params={"ndc": ndc}, timeout=15)
    status_resp.raise_for_status()
    ndc_status = status_resp.json().get("ndcStatus", {})
    rxcui = str(ndc_status.get("rxcui") or "").strip()
    if not rxcui:
        return None

    rel_resp = session.get(RXNORM_RXCUI_NDCS_URL.format(rxcui=rxcui), timeout=15)
    rel_resp.raise_for_status()
    ndc_group = rel_resp.json().get("ndcGroup", {})
    related_ndcs = ndc_group.get("ndcList", {}).get("ndc") or []

    return {
        "source_ndc": ndc,
        "rxcui": rxcui,
        "ndc_status": ndc_status.get("status"),
        "concept_name": ndc_status.get("conceptName"),
        "related_ndcs": [str(x).strip() for x in related_ndcs if x][:25],
        "fetched_at": datetime.now(timezone.utc).isoformat(),
    }


def fetch_and_publish(
    publisher: KafkaJsonPublisher | None,
    cfg: LakehouseConfig,
    limit: int = 50,
    seed_ndcs: list[str] | None = None,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Resolve active openFDA NDCs through NIH RxNorm and publish to `events.rxnorm_map`."""
    session = build_http_session()
    if seed_ndcs is None:
        products = fetch_ndc_products(limit=limit, api_key=cfg.openfda_api_key)
        candidates: list[str] = []
        for p in products:
            pkg = (p.get("packaging_ndcs") or "").split(",")[0].strip()
            candidates.append(pkg or p["product_ndc"])
    else:
        candidates = seed_ndcs[:limit]

    sent = 0
    skipped = 0
    seen: set[str] = set()
    for ndc in candidates:
        if not ndc or ndc in seen:
            continue
        seen.add(ndc)
        mapping = resolve_rxnorm_mapping(session, ndc)
        if not mapping:
            skipped += 1
            continue
        if not dry_run and publisher is not None:
            publisher.publish(mapping, key=mapping["source_ndc"], topic=cfg.kafka_rxnorm_topic)
        sent += 1

    return sent, skipped
