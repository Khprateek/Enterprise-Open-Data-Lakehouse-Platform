from datetime import timedelta

from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.storagelevel import StorageLevel

from .schemas import INVENTORY_RAW_SCHEMA, SALES_RAW_SCHEMA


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


def ensure_dlq_table(spark: SparkSession, domain: str) -> str:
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
            'write.parquet.compression-codec' = 'zstd',
            'write.parquet.compression-level' = '7'
        )
        """
    )
    return dlq_table


def validation_error_expr(domain: str):
    expr = (
        when(col("d._corrupt_record").isNotNull(), lit("MALFORMED_JSON"))
        .when(col("d.event_id").isNull(), lit("MISSING_EVENT_ID"))
        .when(col("d.product_id").isNull(), lit("MISSING_PRODUCT_ID"))
        .when(col("d.timestamp").isNull(), lit("MISSING_TIMESTAMP"))
    )
    if domain == "sales":
        expr = expr.when(
            col("d.revenue").isNull() | (col("d.revenue") < 0),
            lit("INVALID_REVENUE"),
        ).when(
            col("d.units_sold").isNull() | (col("d.units_sold") < 0),
            lit("INVALID_UNITS_SOLD"),
        )
    else:
        expr = expr.when(
            col("d.warehouse_id").isNull(),
            lit("MISSING_WAREHOUSE_ID"),
        ).when(
            col("d.quantity_change").isNull(),
            lit("MISSING_QUANTITY_CHANGE"),
        )
    return expr.otherwise(lit(None))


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

    schema = SALES_RAW_SCHEMA if domain == "sales" else INVENTORY_RAW_SCHEMA
    error_expr = validation_error_expr(domain)
    valid_cols = (
        [
            col("d.event_id"),
            col("d.timestamp").cast("timestamp").alias("timestamp"),
            col("d.product_id"),
            col("d.customer_id"),
            col("d.revenue"),
            col("d.units_sold"),
            col("ingested_at").alias("processing_ts"),
        ]
        if domain == "sales"
        else [
            col("d.event_id"),
            col("d.timestamp").cast("timestamp").alias("timestamp"),
            col("d.product_id"),
            col("d.warehouse_id"),
            col("d.quantity_change"),
            col("d.event_type"),
            col("ingested_at").alias("processing_ts"),
        ]
    )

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
