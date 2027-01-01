"""Adapter 3 (Keyless): openFDA FAERS Adverse Events -> Kafka `events.faers_safety`.

Streams quarterly `.json.zip` bulk partitions directly from `https://api.fda.gov/download.json`
with zero local disk storage (`--scale dev` caps at 2,000 rows; `--scale big` streams millions).
"""

from __future__ import annotations

import io
import json
import zipfile
from typing import Any

from lakehouse.config import LakehouseConfig
from sources.common import KafkaJsonPublisher, build_http_session, load_state, save_state

OPENFDA_DOWNLOAD_MANIFEST = "https://api.fda.gov/download.json"


def normalize_faers_record(raw: dict[str, Any]) -> dict[str, Any] | None:
    """Extract a compact supply-chain safety signal event from a raw FAERS report."""
    report_id = str(raw.get("safetyreportid") or "").strip()
    if not report_id:
        return None

    patient = raw.get("patient") if isinstance(raw.get("patient"), dict) else {}
    drugs = patient.get("drug") if isinstance(patient.get("drug"), list) else []
    ndcs: list[str] = []
    products: list[str] = []
    for d in drugs:
        if not isinstance(d, dict):
            continue
        if d.get("medicinalproduct"):
            products.append(str(d["medicinalproduct"]).strip())
        openfda = d.get("openfda") if isinstance(d.get("openfda"), dict) else {}
        for ndc in openfda.get("product_ndc") or []:
            ndcs.append(str(ndc).strip())

    reactions = patient.get("reaction") if isinstance(patient.get("reaction"), list) else []
    reaction_terms = [
        str(r.get("reactionmeddrapt")).strip()
        for r in reactions
        if isinstance(r, dict) and r.get("reactionmeddrapt")
    ]
    primary_source = (
        raw.get("primarysource") if isinstance(raw.get("primarysource"), dict) else {}
    )

    return {
        "safetyreportid": report_id,
        "receivedate": (raw.get("receivedate") or "").strip() or None,
        "serious": str(raw.get("serious") or "0"),
        "seriousness_death": str(raw.get("seriousnessdeath") or "0"),
        "seriousness_hospitalization": str(raw.get("seriousnesshospitalization") or "0"),
        "occur_country": (raw.get("occurcountry") or "").strip() or None,
        "reporter_country": (primary_source.get("reportercountry") or "").strip() or None,
        "patient_sex": str(patient.get("patientsex") or "") or None,
        "patient_onset_age": str(patient.get("patientonsetage") or "") or None,
        "product_ndcs": sorted(set(ndcs)),
        "medicinal_products": products[:5],
        "reactions": reaction_terms[:5],
    }


def fetch_and_publish(
    publisher: KafkaJsonPublisher | None,
    cfg: LakehouseConfig,
    limit: int = 2000,
    max_partitions: int = 1,
    dry_run: bool = False,
) -> tuple[int, int]:
    """Stream recent FAERS quarterly partitions from openFDA into `events.faers_safety`."""
    session = build_http_session()
    manifest_resp = session.get(OPENFDA_DOWNLOAD_MANIFEST, timeout=30)
    manifest_resp.raise_for_status()
    partitions = (
        manifest_resp.json()
        .get("results", {})
        .get("drug", {})
        .get("event", {})
        .get("partitions", [])
    )
    if not partitions:
        return 0, 0

    # Pick newest partitions first
    selected = sorted(partitions, key=lambda p: p.get("file", ""), reverse=True)[:max_partitions]
    state = load_state()
    sent = 0
    skipped = 0

    for part in selected:
        if sent >= limit:
            break
        url = part["file"]
        resp = session.get(url, timeout=120)
        resp.raise_for_status()
        with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
            json_names = [n for n in zf.namelist() if n.endswith(".json")]
            if not json_names:
                continue
            with zf.open(json_names[0]) as fh:
                payload = json.load(fh)
            for item in payload.get("results", []):
                if sent >= limit:
                    break
                normalized = normalize_faers_record(item)
                if not normalized:
                    skipped += 1
                    continue
                if not dry_run and publisher is not None:
                    key = (
                        normalized["product_ndcs"][0]
                        if normalized["product_ndcs"]
                        else normalized["safetyreportid"]
                    )
                    publisher.publish(normalized, key=key, topic=cfg.kafka_faers_topic)
                sent += 1

        state["openfda_faers_last_partition"] = url

    if not dry_run and publisher is not None:
        save_state(state)
    return sent, skipped
