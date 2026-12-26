"""Canonical raw Kafka event schemas and Lakehouse table schema contracts."""

from pyspark.sql.types import (
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SALES_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("revenue", DoubleType(), True),
        StructField("units_sold", LongType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

INVENTORY_RAW_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("quantity_change", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("_corrupt_record", StringType(), True),
    ]
)

RAW_EVENT_SCHEMAS = {
    "sales": SALES_RAW_SCHEMA,
    "inventory": INVENTORY_RAW_SCHEMA,
}

BRONZE_TABLE_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
    ]
)

DLQ_TABLE_SCHEMA = StructType(
    [
        StructField("kafka_key", StringType(), True),
        StructField("raw_payload", StringType(), True),
        StructField("error_reason", StringType(), True),
        StructField("topic", StringType(), True),
        StructField("partition", IntegerType(), True),
        StructField("offset", LongType(), True),
        StructField("kafka_timestamp", TimestampType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("quarantined_at", TimestampType(), True),
    ]
)

SALES_SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("product_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("revenue", DoubleType(), True),
        StructField("units_sold", LongType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("transformed_at", TimestampType(), True),
    ]
)

INVENTORY_SILVER_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", TimestampType(), True),
        StructField("product_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("quantity_change", LongType(), True),
        StructField("event_type", StringType(), True),
        StructField("ingested_at", TimestampType(), True),
        StructField("transformed_at", TimestampType(), True),
    ]
)

FACT_SALES_SUMMARY_SCHEMA = StructType(
    [
        StructField("event_date", DateType(), True),
        StructField("product_id", StringType(), True),
        StructField("total_revenue", DoubleType(), True),
        StructField("total_units_sold", LongType(), True),
        StructField("transaction_count", LongType(), True),
        StructField("avg_order_value", DoubleType(), True),
    ]
)

FACT_INVENTORY_HEALTH_SCHEMA = StructType(
    [
        StructField("snapshot_date", DateType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("product_id", StringType(), True),
        StructField("current_on_hand", LongType(), True),
        StructField("total_receipts", LongType(), True),
        StructField("total_picks", LongType(), True),
        StructField("daily_turnover_rate", DoubleType(), True),
        StructField("days_of_supply", DoubleType(), True),
        StructField("stockout_risk_status", StringType(), True),
    ]
)


def get_raw_schema(domain: str) -> StructType:
    """Return the raw JSON StructType (including _corrupt_record) for a domain."""
    if domain not in RAW_EVENT_SCHEMAS:
        raise ValueError(f"Unsupported domain: {domain!r}. Expected 'sales' or 'inventory'.")
    return RAW_EVENT_SCHEMAS[domain]


def get_payload_fields(domain: str) -> list[StructField]:
    """Return payload fields excluding the synthetic _corrupt_record field."""
    return [f for f in get_raw_schema(domain).fields if f.name != "_corrupt_record"]
