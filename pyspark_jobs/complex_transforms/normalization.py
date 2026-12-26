from datetime import timedelta

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.types import StructType
from pyspark.storagelevel import StorageLevel

from .schemas import get_payload_fields, get_raw_schema

DEFAULT_ICEBERG_TBLPROPERTIES = """
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7',
    'gc.enabled' = 'true',
    'history.expire.max-snapshot-age-ms' = '86400000',
    'history.expire.min-snapshots-to-keep' = '10'
""".strip()


def resolve_source_table(spark: SparkSession, candidates: list[str]) -> str | None:
    """Return the first existing non-empty table; surface real storage/catalog errors."""
    existing_empty = None
    for candidate in candidates:
        try:
            if not spark.catalog.tableExists(candidate):
                continue
            if not spark.table(candidate).isEmpty():
                return candidate
            if existing_empty is None:
                existing_empty = candidate
        except AnalysisException as exc:
            print(f"⚠️ Source table unavailable ({candidate}): {exc}")
    return existing_empty


def ensure_bronze_table(spark: SparkSession, domain: str) -> str:
    """Create the Bronze raw_events Iceberg table for the domain if missing."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS nessie.{domain}")
    raw_table = f"nessie.{domain}.raw_events"
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {raw_table} (
            kafka_key STRING,
            raw_payload STRING,
            topic STRING,
            partition INT,
            offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingested_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return raw_table


def ensure_silver_table(spark: SparkSession, domain: str) -> str:
    """Create the Silver structured_events Iceberg table for the domain if missing."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS nessie.{domain}")
    silver_table = f"nessie.{domain}.structured_events"
    if domain == "sales":
        domain_cols = """
            customer_id STRING,
            revenue DOUBLE,
            units_sold BIGINT,"""
    elif domain == "inventory":
        domain_cols = """
            warehouse_id STRING,
            quantity_change BIGINT,
            event_type STRING,"""
    else:
        raise ValueError(f"Unsupported domain: {domain!r}")

    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {silver_table} (
            event_id STRING,
            timestamp TIMESTAMP,
            product_id STRING,{domain_cols}
            ingested_at TIMESTAMP,
            transformed_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(timestamp))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return silver_table


def ensure_dlq_table(spark: SparkSession, domain: str) -> str:
    """Create the partitioned DLQ quarantine Iceberg table for the domain if missing."""
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS nessie.{domain}")
    dlq_table = f"nessie.{domain}.dlq_events"
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {dlq_table} (
            kafka_key STRING,
            raw_payload STRING,
            error_reason STRING,
            topic STRING,
            partition INT,
            offset BIGINT,
            kafka_timestamp TIMESTAMP,
            ingested_at TIMESTAMP,
            quarantined_at TIMESTAMP
        ) USING iceberg
        PARTITIONED BY (days(ingested_at))
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return dlq_table


def ensure_domain_tables(spark: SparkSession, domain: str) -> tuple[str, str, str]:
    """Ensure Bronze, Silver, and DLQ tables exist for a domain."""
    return (
        ensure_bronze_table(spark, domain),
        ensure_silver_table(spark, domain),
        ensure_dlq_table(spark, domain),
    )


def validation_error_expr(domain: str, struct_alias: str = "d"):
    """Return the unified validation classification Column for parsed JSON payloads."""
    if domain not in {"sales", "inventory"}:
        raise ValueError(f"Unsupported domain: {domain!r}")

    expr = (
        when(col(f"{struct_alias}._corrupt_record").isNotNull(), lit("MALFORMED_JSON"))
        .when(col(f"{struct_alias}.event_id").isNull(), lit("MISSING_EVENT_ID"))
        .when(col(f"{struct_alias}.product_id").isNull(), lit("MISSING_PRODUCT_ID"))
        .when(col(f"{struct_alias}.timestamp").isNull(), lit("MISSING_TIMESTAMP"))
    )
    if domain == "sales":
        expr = expr.when(
            col(f"{struct_alias}.revenue").isNull() | (col(f"{struct_alias}.revenue") < 0),
            lit("INVALID_REVENUE"),
        ).when(
            col(f"{struct_alias}.units_sold").isNull() | (col(f"{struct_alias}.units_sold") < 0),
            lit("INVALID_UNITS_SOLD"),
        )
    else:
        expr = expr.when(
            col(f"{struct_alias}.warehouse_id").isNull(),
            lit("MISSING_WAREHOUSE_ID"),
        ).when(
            col(f"{struct_alias}.quantity_change").isNull(),
            lit("MISSING_QUANTITY_CHANGE"),
        )
    return expr.otherwise(lit(None))


def silver_projection_columns(domain: str, struct_alias: str = "d") -> list:
    """Return typed Silver column expressions from the canonical domain payload schema."""
    return [
        col(f"{struct_alias}.{field.name}").cast("timestamp").alias(field.name)
        if field.name == "timestamp"
        else col(f"{struct_alias}.{field.name}").alias(field.name)
        for field in get_payload_fields(domain)
    ]


def parse_and_classify_raw_df(
    raw_df: DataFrame, domain: str, schema: StructType | None = None
) -> DataFrame:
    """Parse raw Kafka JSON payloads once in PERMISSIVE mode and classify errors."""
    raw_schema = schema or get_raw_schema(domain)
    return raw_df.select(
        col("kafka_key"),
        col("raw_payload"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_timestamp"),
        col("ingested_at"),
        from_json(
            col("raw_payload"),
            raw_schema,
            {"columnNameOfCorruptRecord": "_corrupt_record", "mode": "PERMISSIVE"},
        ).alias("d"),
    ).withColumn("error_reason", validation_error_expr(domain, struct_alias="d"))


def project_silver_output(valid_df: DataFrame, domain: str) -> DataFrame:
    """Project valid classified rows into the Silver structured_events schema."""
    return valid_df.select(
        *silver_projection_columns(domain, struct_alias="d"),
        col("ingested_at"),
        current_timestamp().alias("transformed_at"),
    )


def project_dlq_output(dlq_df: DataFrame) -> DataFrame:
    """Project invalid classified rows into the DLQ quarantine schema."""
    return dlq_df.select(
        col("kafka_key"),
        col("raw_payload"),
        col("error_reason"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("kafka_timestamp"),
        col("ingested_at"),
        current_timestamp().alias("quarantined_at"),
    )


def load_normalized_events(
    spark: SparkSession, domain: str, source_table: str, watermark, lookback_minutes: int
):
    """
    Normalize Silver or validated Bronze (quarantining invalid Bronze rows to DLQ) into
    (incremental_events_df, full_valid_events_df) with uniform TIMESTAMP & processing_ts.
    """
    if source_table.endswith(".structured_events"):
        full_df = spark.table(source_table).withColumn("processing_ts", col("transformed_at"))
        incr_df = full_df
        if watermark is not None:
            incr_df = full_df.filter(
                col("processing_ts") >= lit(watermark - timedelta(minutes=lookback_minutes))
            )
        return incr_df, full_df

    schema = get_raw_schema(domain)
    error_expr = validation_error_expr(domain)
    valid_cols = [
        *silver_projection_columns(domain, struct_alias="d"),
        col("ingested_at").alias("processing_ts"),
    ]

    raw_incr = spark.table(source_table)
    if watermark is not None:
        raw_incr = raw_incr.filter(
            col("ingested_at") >= lit(watermark - timedelta(minutes=lookback_minutes))
        )

    classified = (
        raw_incr.select(
            "kafka_key",
            "raw_payload",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "ingested_at",
            from_json(
                col("raw_payload"),
                schema,
                {"columnNameOfCorruptRecord": "_corrupt_record", "mode": "PERMISSIVE"},
            ).alias("d"),
        )
        .withColumn("error_reason", error_expr)
        .persist(StorageLevel.MEMORY_AND_DISK)
    )

    dlq_df = classified.filter(col("error_reason").isNotNull())
    if not dlq_df.isEmpty():
        dlq_table = ensure_dlq_table(spark, domain)
        dlq_df.select(
            "kafka_key",
            "raw_payload",
            "error_reason",
            "topic",
            "partition",
            "offset",
            "kafka_timestamp",
            "ingested_at",
            current_timestamp().alias("quarantined_at"),
        ).writeTo(dlq_table).append()
        print(f"🚨 Quarantined invalid Bronze {domain} records to {dlq_table}.")

    incr_df = classified.filter(col("error_reason").isNull()).select(*valid_cols)
    classified.unpersist()

    full_valid_df = (
        spark.table(source_table)
        .select(
            from_json(
                col("raw_payload"),
                schema,
                {"columnNameOfCorruptRecord": "_corrupt_record", "mode": "PERMISSIVE"},
            ).alias("d"),
            col("ingested_at"),
        )
        .filter(error_expr.isNull())
        .select(*valid_cols)
    )
    return incr_df, full_valid_df
