"""Contract-driven JSON parsing, validation error classification, and DLQ quarantine routing."""

from __future__ import annotations

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.functions import (
    coalesce,
    col,
    current_timestamp,
    from_json,
    lit,
    to_date,
    trim,
    when,
)

from ..catalog.contracts import SchemaContract

DEFAULT_ICEBERG_TBLPROPERTIES = """
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7',
    'gc.enabled' = 'true',
    'history.expire.max-snapshot-age-ms' = '86400000',
    'history.expire.min-snapshots-to-keep' = '10'
""".strip()

DLQ_TABLE = "nessie.quarantine.dlq_events"


def ensure_dlq_table(spark: SparkSession) -> str:
    """Create the partitioned global DLQ quarantine Iceberg table if missing."""
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.quarantine")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {DLQ_TABLE} (
            contract_name STRING,
            contract_version STRING,
            kafka_key STRING,
            raw_payload STRING,
            error_reason STRING,
            topic STRING,
            partition INT,
            offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingested_at TIMESTAMP,
            quarantined_at TIMESTAMP,
            replayed BOOLEAN
        ) USING iceberg
        PARTITIONED BY (contract_name, days(ingested_at))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return DLQ_TABLE


def build_contract_error_expr(contract: SchemaContract, struct_alias: str = "d") -> Column:
    """Build a single Spark validation Column from a YAML SchemaContract."""
    expr = when(col(f"{struct_alias}._corrupt_record").isNotNull(), lit("MALFORMED_JSON"))

    for field in contract.fields:
        f_col = col(f"{struct_alias}.{field.name}")
        if field.required:
            if field.type_name == "string":
                expr = expr.when(
                    f_col.isNull() | (trim(f_col) == ""),
                    lit(f"MISSING_{field.name.upper()}"),
                )
            elif field.type_name == "date":
                parsed_date = coalesce(to_date(f_col), to_date(f_col, "yyyyMMdd"))
                expr = expr.when(
                    f_col.isNull() | parsed_date.isNull(),
                    lit(f"INVALID_DATE_{field.name.upper()}"),
                )
            else:
                expr = expr.when(f_col.isNull(), lit(f"MISSING_{field.name.upper()}"))
        elif field.type_name == "date":
            parsed_date = coalesce(to_date(f_col), to_date(f_col, "yyyyMMdd"))
            expr = expr.when(
                f_col.isNotNull() & (trim(f_col) != "") & parsed_date.isNull(),
                lit(f"INVALID_DATE_{field.name.upper()}"),
            )

        if field.allowed_values:
            expr = expr.when(
                f_col.isNotNull() & (~f_col.isin(list(field.allowed_values))),
                lit(f"INVALID_ENUM_{field.name.upper()}"),
            )

    return expr.otherwise(lit(None).cast("string"))


def parse_and_validate_json(
    raw_df: DataFrame,
    contract: SchemaContract,
    payload_col: str = "raw_payload",
) -> DataFrame:
    """Parse raw JSON once in PERMISSIVE mode and tag every row with `error_reason` (null = valid)."""
    raw_schema = contract.raw_spark_schema(include_corrupt_record=True)
    return raw_df.select(
        col("kafka_key"),
        col(payload_col).alias("raw_payload"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_timestamp"),
        col("ingested_at"),
        from_json(
            col(payload_col),
            raw_schema,
            {"columnNameOfCorruptRecord": "_corrupt_record", "mode": "PERMISSIVE"},
        ).alias("d"),
    ).withColumn("error_reason", build_contract_error_expr(contract, struct_alias="d"))


def project_dlq_records(dlq_df: DataFrame, contract: SchemaContract) -> DataFrame:
    """Project invalid classified rows into the canonical DLQ quarantine schema."""
    return dlq_df.select(
        lit(contract.name).alias("contract_name"),
        lit(contract.version).alias("contract_version"),
        col("kafka_key"),
        col("raw_payload"),
        col("error_reason"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_timestamp"),
        col("ingested_at"),
        current_timestamp().alias("quarantined_at"),
        lit(False).alias("replayed"),
    )
