"""Isolated PII Token Vault stored in `nessie.governance.pii_token_vault`."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, lit

from ..quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES

VAULT_TABLE = "nessie.governance.pii_token_vault"


def ensure_pii_vault_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.governance")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {VAULT_TABLE} (
            token_id STRING,
            entity_domain STRING,
            field_name STRING,
            raw_value STRING,
            created_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (entity_domain)
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return VAULT_TABLE


def register_vault_tokens(
    spark: SparkSession,
    df: DataFrame,
    raw_col: str,
    token_col: str,
    entity_domain: str,
    field_name: str,
) -> int:
    """Idempotently register newly observed (token_id -> raw_value) mappings into the isolated vault."""
    ensure_pii_vault_table(spark)
    candidates = (
        df.select(
            col(token_col).alias("token_id"),
            col(raw_col).cast("string").alias("raw_value"),
        )
        .filter(col("token_id").isNotNull() & col("raw_value").isNotNull())
        .dropDuplicates(["token_id"])
    )
    if candidates.isEmpty():
        return 0

    existing = (
        spark.table(VAULT_TABLE)
        .filter((col("entity_domain") == entity_domain) & (col("field_name") == field_name))
        .select("token_id")
    )
    new_mappings = (
        candidates.join(existing, on="token_id", how="left_anti")
        .withColumn("entity_domain", lit(entity_domain))
        .withColumn("field_name", lit(field_name))
        .withColumn("created_at", current_timestamp())
        .select("token_id", "entity_domain", "field_name", "raw_value", "created_at")
    )
    count = new_mappings.count()
    if count > 0:
        new_mappings.coalesce(1).write.format("iceberg").mode("append").save(VAULT_TABLE)
    return count


def shred_vault_token(spark: SparkSession, token_id: str) -> None:
    """Crypto-shred a token mapping from the isolated PII vault (GDPR Article 17 step 1)."""
    ensure_pii_vault_table(spark)
    safe_token = token_id.replace("'", "''")
    spark.sql(f"DELETE FROM {VAULT_TABLE} WHERE token_id = '{safe_token}'")
