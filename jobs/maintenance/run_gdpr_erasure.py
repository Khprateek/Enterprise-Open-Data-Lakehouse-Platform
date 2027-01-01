"""
GDPR Article 17 Right-to-Erasure Job (Crypto-Shredding + Iceberg Redaction + Nessie WAP).

Usage:
    spark-submit jobs/maintenance/run_gdpr_erasure.py --token tok_...
    spark-submit jobs/maintenance/run_gdpr_erasure.py --raw-value "100 Main St"

Executes atomically on an isolated Project Nessie branch:
  1. Crypto-shreds the token mapping from `nessie.governance.pii_token_vault`.
  2. Nullifies the erased token across all registered Silver PII columns.
  3. Appends an immutable compliance record to `nessie.governance.gdpr_erasure_audit`.
  4. Merges the branch atomically into `main`.
"""

from __future__ import annotations

import argparse
import sys
import uuid
from pathlib import Path

from pyspark.sql import SparkSession

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.catalog.nessie_wap import NessieWapClient  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.governance.pii_vault import shred_vault_token  # noqa: E402
from lakehouse.governance.tokenization import deterministic_token  # noqa: E402
from lakehouse.quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402

GDPR_AUDIT_TABLE = "nessie.governance.gdpr_erasure_audit"

# Registered (table, token_column) targets across Silver tables
PII_TOKEN_TARGETS: tuple[tuple[str, str], ...] = (
    ("nessie.silver.fact_disruptions", "firm_address_token"),
    ("nessie.silver.fact_safety_events", "patient_onset_age_token"),
)


def ensure_gdpr_audit_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.governance")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {GDPR_AUDIT_TABLE} (
            erasure_id STRING,
            token_id STRING,
            scrubbed_targets STRING,
            erased_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return GDPR_AUDIT_TABLE


def resolve_target_token(token: str | None, raw_value: str | None, pii_salt: str) -> str:
    """Resolve either an explicit `tok_...` or compute its deterministic token from raw PII."""
    if token and token.strip():
        return token.strip()
    if raw_value is not None:
        computed = deterministic_token(raw_value, pii_salt)
        if computed:
            return computed
    raise ValueError("Provide either --token or a non-empty --raw-value for GDPR erasure.")


def execute_gdpr_erasure(
    spark: SparkSession,
    token_id: str,
    targets: tuple[tuple[str, str], ...] = PII_TOKEN_TARGETS,
) -> list[str]:
    """Crypto-shred vault mapping, scrub Silver token columns, and log GDPR audit entry."""
    shred_vault_token(spark, token_id)

    safe_token = token_id.replace("'", "''")
    scrubbed: list[str] = []
    for table_name, col_name in targets:
        if not spark.catalog.tableExists(table_name):
            continue
        spark.sql(f"UPDATE {table_name} SET {col_name} = NULL WHERE {col_name} = '{safe_token}'")
        scrubbed.append(f"{table_name}.{col_name}")

    ensure_gdpr_audit_table(spark)
    erasure_id = f"gdpr_{uuid.uuid4().hex[:12]}"
    targets_str = ", ".join(scrubbed).replace("'", "''")
    spark.sql(
        f"""
        INSERT INTO {GDPR_AUDIT_TABLE}
        VALUES ('{erasure_id}', '{safe_token}', '{targets_str}', current_timestamp())
        """
    )
    return scrubbed


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="GDPR Article 17 Crypto-Shredding & Erasure")
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument("--token", help="Explicit deterministic PII token ID (tok_...)")
    group.add_argument("--raw-value", help="Raw PII value to hash and erase")
    args = parser.parse_args(argv)

    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    token_id = resolve_target_token(args.token, args.raw_value, cfg.pii_token_salt)

    wap = NessieWapClient(cfg.nessie_uri)
    branch = wap.build_wap_branch_name("gdpr_erasure")
    wap.create_branch(branch, source_ref=cfg.nessie_ref)
    print(f"[GDPR] Created isolated Nessie branch: {branch}")

    spark = get_spark_session(env=env, app_name="Lakehouse-GDPR-Erasure", nessie_ref=branch)
    spark.sparkContext.setLogLevel("WARN")
    try:
        scrubbed = execute_gdpr_erasure(spark, token_id)
        wap.merge_branch(branch, into_branch=cfg.nessie_ref)
        print(f"[GDPR] Erased token {token_id} across {len(scrubbed)} target(s) -> {cfg.nessie_ref}.")
        wap.delete_branch(branch)
        print(f"[GDPR] Cleaned up branch {branch}.")
    except Exception:
        print(f"[GDPR] FAILED — keeping branch {branch} (`{cfg.nessie_ref}` untouched).")
        raise
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
