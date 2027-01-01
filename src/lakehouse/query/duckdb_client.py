"""
Embedded DuckDB OLAP Query Engine over Apache Iceberg + Project Nessie + S3 (SeaweedFS / R2).

Zero-container, zero-idle-RAM sub-second SQL queries directly over Iceberg in Python.
"""

from __future__ import annotations

import json
import urllib.parse
import urllib.request
from typing import Any

from ..config import LakehouseConfig, get_config


def resolve_iceberg_metadata_location(
    nessie_uri: str, namespace: str, table: str, ref: str = "main"
) -> str:
    """Ask Project Nessie REST v1 for the active Iceberg metadataLocation of a table."""
    base = nessie_uri.rstrip("/")
    encoded_ref = urllib.parse.quote(ref, safe="")
    url = f"{base}/trees/tree/{encoded_ref}/contents"
    payload = json.dumps({"requestedKeys": [{"elements": [namespace, table]}]}).encode("utf-8")
    req = urllib.request.Request(
        url,
        data=payload,
        headers={"Content-Type": "application/json", "Accept": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=10) as resp:
        data = json.loads(resp.read().decode("utf-8"))
    contents = data.get("contents", [])
    if not contents:
        raise KeyError(f"Iceberg table {namespace}.{table} not found on Nessie ref {ref!r}")
    location = contents[0].get("content", {}).get("metadataLocation")
    if not location:
        raise KeyError(f"No metadataLocation returned for {namespace}.{table}")
    return str(location)


def connect_duckdb(cfg: LakehouseConfig | None = None):
    """Open an in-memory DuckDB connection configured for Iceberg + S3/R2 path-style access."""
    import duckdb

    c = cfg or get_config(env="local")
    con = duckdb.connect(":memory:")
    con.execute("INSTALL iceberg; LOAD iceberg;")
    con.execute("INSTALL httpfs; LOAD httpfs;")

    endpoint_no_scheme = c.s3_endpoint.replace("https://", "").replace("http://", "").rstrip("/")
    use_ssl = "true" if c.s3_endpoint.lower().startswith("https://") else "false"
    con.execute(f"SET s3_endpoint='{endpoint_no_scheme}';")
    con.execute(f"SET s3_region='{c.aws_region}';")
    con.execute(f"SET s3_access_key_id='{c.aws_access_key_id}';")
    con.execute(f"SET s3_secret_access_key='{c.aws_secret_access_key}';")
    con.execute("SET s3_url_style='path';")
    con.execute(f"SET s3_use_ssl={use_ssl};")
    return con


def query_iceberg_table(
    namespace: str,
    table: str,
    sql_template: str = "SELECT * FROM tbl LIMIT 20",
    ref: str | None = None,
    cfg: LakehouseConfig | None = None,
) -> tuple[list[str], list[tuple[Any, ...]]]:
    """Resolve an Iceberg table via Nessie and run DuckDB SQL against it (`tbl` alias)."""
    c = cfg or get_config(env="local")
    metadata_loc = resolve_iceberg_metadata_location(
        c.nessie_uri, namespace, table, ref=ref or c.nessie_ref
    )
    con = connect_duckdb(c)
    try:
        con.execute(
            f"CREATE OR REPLACE VIEW tbl AS SELECT * FROM iceberg_scan('{metadata_loc}');"
        )
        rel = con.execute(sql_template)
        cols = [d[0] for d in rel.description]
        rows = rel.fetchall()
        return cols, rows
    finally:
        con.close()
