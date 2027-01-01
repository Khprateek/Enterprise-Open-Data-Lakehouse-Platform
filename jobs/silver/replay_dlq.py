"""
DLQ Replay Job: Re-evaluates quarantined rows in `nessie.quarantine.dlq_events`
against the latest YAML schema contract and promotes recovered rows into Silver.
"""

from __future__ import annotations

import sys
from pathlib import Path

from pyspark.sql.functions import col

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(_PROJECT_ROOT))
sys.path.insert(0, str(_PROJECT_ROOT / "src"))

from jobs.silver.refine_disruptions import (  # noqa: E402
    SILVER_DISRUPTIONS_TABLE,
    ensure_silver_disruptions_table,
    merge_silver_disruptions,
    project_silver_disruptions,
)
from lakehouse.catalog.contracts import load_schema_contract  # noqa: E402
from lakehouse.config import get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.governance.pii_vault import register_vault_tokens  # noqa: E402
from lakehouse.quality.dlq_router import (  # noqa: E402
    DLQ_TABLE,
    ensure_dlq_table,
    parse_and_validate_json,
)
from lakehouse.spark import get_spark_session  # noqa: E402


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    spark = get_spark_session(env=env, app_name="Silver-DLQ-Replay")
    spark.sparkContext.setLogLevel("WARN")

    try:
        ensure_dlq_table(spark)
        ensure_silver_disruptions_table(spark)
        contract = load_schema_contract("drug_disruptions")

        pending_dlq = spark.table(DLQ_TABLE).filter(
            (col("contract_name") == contract.name) & (col("replayed") == False)  # noqa: E712
        )
        if pending_dlq.isEmpty():
            print("[DLQ-REPLAY] No pending quarantined rows to replay.")
            return

        reclassified = parse_and_validate_json(pending_dlq, contract)
        recovered = reclassified.filter(col("error_reason").isNull())
        if recovered.isEmpty():
            print("[DLQ-REPLAY] Quarantined rows still fail current schema contract; nothing promoted.")
            return

        silver_df = project_silver_disruptions(recovered, cfg.pii_token_salt)
        register_vault_tokens(
            spark,
            silver_df,
            raw_col="_raw_firm_address",
            token_col="firm_address_token",
            entity_domain="drug_disruptions",
            field_name="firm_address",
        )
        merge_silver_disruptions(spark, silver_df, SILVER_DISRUPTIONS_TABLE)

        recovered.select("topic", "partition", "offset").dropDuplicates().createOrReplaceTempView(
            "replayed_coords"
        )
        spark.sql(
            f"""
            MERGE INTO {DLQ_TABLE} t
            USING replayed_coords s
            ON t.topic = s.topic AND t.partition = s.partition AND t.offset = s.offset
            WHEN MATCHED THEN UPDATE SET t.replayed = true
            """
        )
        print("[DLQ-REPLAY] Successfully replayed recovered records into Silver and marked replayed=true.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
