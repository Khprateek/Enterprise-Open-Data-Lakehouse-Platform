"""
Project Nessie Write-Audit-Publish (WAP) Engine.

Lifecycle per batch run:
  1. Create an isolated Nessie branch from `main` (e.g. `wap_silver_disruptions_20270101_173000`).
  2. Point Spark's `nessie` catalog session to the WAP branch and execute writes.
  3. Run declarative WAP data-quality audits against the isolated branch.
  4. If all audits pass: atomically merge WAP branch into `main` and delete the WAP branch
     (returning Nessie to single-branch state for safe Iceberg GC).
  5. If any audit fails: keep the WAP branch isolated for debugging, never touch `main`,
     and raise WapAuditError.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any


class WapAuditError(RuntimeError):
    """Raised when one or more Write-Audit-Publish quality gates fail."""


@dataclass(frozen=True)
class NessieRef:
    name: str
    ref_type: str
    hash: str


class NessieWapClient:
    """Minimal zero-dependency Nessie REST v1 client for WAP branching, merges, and tagging."""

    def __init__(self, nessie_uri: str, timeout_sec: int = 10) -> None:
        self.base_url = nessie_uri.rstrip("/")
        self.timeout_sec = timeout_sec

    def _request(
        self, method: str, path: str, payload: dict[str, Any] | None = None
    ) -> dict[str, Any]:
        url = f"{self.base_url}{path}"
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {
            "Accept": "application/json",
            "User-Agent": "Lakehouse-Nessie-WAP",
        }
        if data is not None:
            headers["Content-Type"] = "application/json"

        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_sec) as resp:
                raw = resp.read().decode("utf-8").strip()
                return json.loads(raw) if raw else {}
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise RuntimeError(f"Nessie {method} {path} failed ({exc.code}): {body}") from exc

    def list_references(self) -> list[NessieRef]:
        resp = self._request("GET", "/trees")
        return [
            NessieRef(name=r["name"], ref_type=r.get("type", "BRANCH"), hash=r.get("hash", ""))
            for r in resp.get("references", [])
            if r.get("name")
        ]

    def get_reference(self, name: str) -> NessieRef:
        encoded = urllib.parse.quote(name, safe="")
        resp = self._request("GET", f"/trees/tree/{encoded}")
        return NessieRef(
            name=resp["name"],
            ref_type=resp.get("type", "BRANCH"),
            hash=resp["hash"],
        )

    def create_branch(self, branch_name: str, source_ref: str = "main") -> NessieRef:
        base = self.get_reference(source_ref)
        encoded_source = urllib.parse.quote(source_ref, safe="")
        payload = {"type": "BRANCH", "name": branch_name, "hash": base.hash}
        resp = self._request("POST", f"/trees/tree?sourceRefName={encoded_source}", payload=payload)
        return NessieRef(
            name=resp["name"],
            ref_type=resp.get("type", "BRANCH"),
            hash=resp["hash"],
        )

    def merge_branch(self, from_branch: str, into_branch: str = "main") -> dict[str, Any]:
        src = self.get_reference(from_branch)
        dst = self.get_reference(into_branch)
        encoded_dst = urllib.parse.quote(into_branch, safe="")
        encoded_hash = urllib.parse.quote(dst.hash, safe="")
        payload = {
            "fromRefName": src.name,
            "fromHash": src.hash,
            "keepIndividualCommits": False,
        }
        return self._request(
            "POST",
            f"/trees/branch/{encoded_dst}/merge?expectedHash={encoded_hash}",
            payload=payload,
        )

    def delete_branch(self, branch_name: str) -> None:
        ref = self.get_reference(branch_name)
        encoded_name = urllib.parse.quote(branch_name, safe="")
        encoded_hash = urllib.parse.quote(ref.hash, safe="")
        self._request("DELETE", f"/trees/branch/{encoded_name}?expectedHash={encoded_hash}")

    def create_tag(self, tag_name: str, source_ref: str = "main") -> NessieRef:
        base = self.get_reference(source_ref)
        encoded_source = urllib.parse.quote(source_ref, safe="")
        payload = {"type": "TAG", "name": tag_name, "hash": base.hash}
        resp = self._request("POST", f"/trees/tree?sourceRefName={encoded_source}", payload=payload)
        return NessieRef(
            name=resp["name"],
            ref_type=resp.get("type", "TAG"),
            hash=resp["hash"],
        )

    @staticmethod
    def build_wap_branch_name(job_name: str, now_utc: datetime | None = None) -> str:
        ts = (now_utc or datetime.now(timezone.utc)).strftime("%Y%m%d_%H%M%S")
        safe_job = "".join(c if c.isalnum() or c == "_" else "_" for c in job_name.lower())
        return f"wap_{safe_job}_{ts}"
