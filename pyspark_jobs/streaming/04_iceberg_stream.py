import json
import os
import time

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.storagelevel import StorageLevel

# Setup Spark with Iceberg and Nessie configurations
# Packages are provided via spark-submit (--packages), avoiding duplicate Ivy resolution
spark = (
    SparkSession.builder.appName("Iceberg-Streaming-Pipeline")
    .config(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
    )
    .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
    .config("spark.sql.catalog.nessie.ref", "main")
    .config("spark.sql.catalog.nessie.warehouse", "s3://warehouse")
    .config("spark.sql.catalog.nessie.s3.endpoint", "http://s3:4566")
    .config("spark.sql.catalog.nessie.client.region", "us-east-1")
    .config("spark.sql.catalog.nessie.s3.region", "us-east-1")
    .config("spark.sql.catalog.nessie.s3.access-key-id", "test")
    .config("spark.sql.catalog.nessie.s3.secret-access-key", "test")
    .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
    .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    .config("spark.hadoop.fs.s3a.endpoint", "http://s3:4566")
    .config("spark.hadoop.fs.s3a.access.key", "test")
    .config("spark.hadoop.fs.s3a.secret.key", "test")
    .config("spark.hadoop.fs.s3a.path.style.access", "true")
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    .config("spark.sql.parquet.compression.codec", "zstd")
    .config("spark.sql.catalog.nessie.table-default.write.parquet.compression-codec", "zstd")
    .config("spark.sql.catalog.nessie.table-default.write.parquet.compression-level", "7")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print("Spark Session Created. Iceberg Nessie Catalog Initialized.")

# ── Schemas ───────────────────────────────────────────────────────────────────
inventory_schema = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("warehouse_id", StringType(), True),
        StructField("quantity_change", LongType(), True),
        StructField("event_type", StringType(), True),
    ]
)

sales_schema = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("timestamp", DoubleType(), True),
        StructField("product_id", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("revenue", DoubleType(), True),
        StructField("units_sold", LongType(), True),
    ]
)

# ── Initialization ────────────────────────────────────────────────────────────
print("Initializing Iceberg Namespaces and Tables...")
spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.inventory")
spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.sales")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.inventory.raw_events (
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
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.sales.raw_events (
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
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.inventory.structured_events (
    event_id STRING,
    timestamp TIMESTAMP,
    product_id STRING,
    warehouse_id STRING,
    quantity_change BIGINT,
    event_type STRING,
    ingested_at TIMESTAMP,
    transformed_at TIMESTAMP
) USING iceberg
PARTITIONED BY (days(timestamp))
TBLPROPERTIES (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.sales.structured_events (
    event_id STRING,
    timestamp TIMESTAMP,
    product_id STRING,
    customer_id STRING,
    revenue DOUBLE,
    units_sold BIGINT,
    ingested_at TIMESTAMP,
    transformed_at TIMESTAMP
) USING iceberg
PARTITIONED BY (days(timestamp))
TBLPROPERTIES (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.inventory.dlq_events (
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
TBLPROPERTIES (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")

spark.sql("""
CREATE TABLE IF NOT EXISTS nessie.sales.dlq_events (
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
TBLPROPERTIES (
    'write.parquet.compression-codec' = 'zstd',
    'write.parquet.compression-level' = '7'
)
""")




def start_stream(topic, domain, schema):
    raw_table = f"nessie.{domain}.raw_events"
    silver_table = f"nessie.{domain}.structured_events"
    dlq_table = f"nessie.{domain}.dlq_events"
    max_offsets = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "25000"))

    print(f"Streaming {topic} -> Bronze: {raw_table} | Silver: {silver_table} | DLQ: {dlq_table}...")

    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", topic)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", max_offsets)
        .option("minPartitions", 4)
        .load()
    )

    raw_df = df.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_payload"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )

    schema_with_corrupt = StructType(
        schema.fields + [StructField("_corrupt_record", StringType(), True)]
    )

    def process_micro_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        classified_df = None

        try:
            # 1. Bronze: save raw Kafka payload untouched for replay & other teams
            batch_df.coalesce(4).write.format("iceberg").mode("append").save(raw_table)

            # 2. Parse JSON once in PERMISSIVE mode (captures broken JSON in _corrupt_record)
            parsed = batch_df.select(
                col("kafka_key"),
                col("raw_payload"),
                col("topic"),
                col("partition"),
                col("offset"),
                col("kafka_timestamp"),
                col("ingested_at"),
                from_json(
                    col("raw_payload"),
                    schema_with_corrupt,
                    {"columnNameOfCorruptRecord": "_corrupt_record", "mode": "PERMISSIVE"},
                ).alias("data"),
            )

            # 3. Classify bad rows vs valid rows
            error_expr = (
                when(col("data._corrupt_record").isNotNull(), lit("MALFORMED_JSON"))
                .when(col("data.event_id").isNull(), lit("MISSING_EVENT_ID"))
                .when(col("data.product_id").isNull(), lit("MISSING_PRODUCT_ID"))
            )
            if domain == "sales":
                error_expr = error_expr.when(
                    col("data.revenue").isNull() | (col("data.revenue") < 0),
                    lit("INVALID_REVENUE"),
                )
            elif domain == "inventory":
                error_expr = error_expr.when(
                    col("data.warehouse_id").isNull(),
                    lit("MISSING_WAREHOUSE_ID"),
                )
            error_expr = error_expr.otherwise(lit(None))

            classified_df = parsed.withColumn("error_reason", error_expr).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            valid_df = classified_df.filter(col("error_reason").isNull())
            dlq_df = classified_df.filter(col("error_reason").isNotNull())

            # 4. Silver: write clean, typed columns
            if not valid_df.isEmpty():
                field_cols = [
                    col(f"data.{f.name}").cast("timestamp").alias(f.name)
                    if f.name == "timestamp"
                    else col(f"data.{f.name}")
                    for f in schema.fields
                ]
                valid_output = valid_df.select(
                    *field_cols,
                    col("ingested_at"),
                    current_timestamp().alias("transformed_at"),
                )
                valid_output.coalesce(4).write.format("iceberg").mode("append").save(silver_table)

            # 5. DLQ: quarantine bad rows without crashing the stream
            if not dlq_df.isEmpty():
                dlq_output = dlq_df.select(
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
                dlq_output.coalesce(1).write.format("iceberg").mode("append").save(dlq_table)
        finally:
            if classified_df is not None:
                classified_df.unpersist()
            batch_df.unpersist()

    chkpt_base = os.environ.get(
        "CHECKPOINT_BASE_DIR", "/opt/spark/work-dir/streaming/checkpoints"
    ).rstrip("/")
    chkpt_path = f"{chkpt_base}/v3_iceberg_{domain}_unified_chkpt"

    return (
        raw_df.writeStream.trigger(processingTime="5 seconds")
        .option("checkpointLocation", chkpt_path)
        .foreachBatch(process_micro_batch)
        .start()
    )


# ── Start Streams ─────────────────────────────────────────────────────────────
inv_query = start_stream("inventory_events", "inventory", inventory_schema)
sales_query = start_stream("sales_events", "sales", sales_schema)

print("Both streams are running! Metrics reporting active.")

metrics_file = "/opt/spark/work-dir/metrics_iceberg.json"


def write_atomic_metrics(data):
    try:
        temp_file = f"{metrics_file}.tmp"
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(temp_file, metrics_file)
    except Exception as exc:
        print(f"[WARN] Failed writing atomic metrics file {metrics_file}: {exc}")


# Immediately register active queries in metrics file
write_atomic_metrics(
    {
        "inventory": {
            "id": str(inv_query.id),
            "name": "inventory",
            "inputRowsPerSecond": 0.0,
            "processedRowsPerSecond": 0.0,
            "batchDuration": 0,
            "batchId": 0,
        },
        "sales": {
            "id": str(sales_query.id),
            "name": "sales",
            "inputRowsPerSecond": 0.0,
            "processedRowsPerSecond": 0.0,
            "batchDuration": 0,
            "batchId": 0,
        },
        "inputRate": 0.0,
        "procRate": 0.0,
        "duration": 0.0,
    }
)

try:
    while True:
        metrics = {}
        for q, name in [(inv_query, "inventory"), (sales_query, "sales")]:
            if q.exception():
                print(f"[CRITICAL] Stream failed: {q.exception()}")
                inv_query.stop()
                sales_query.stop()
                raise q.exception()
            if q.lastProgress:
                prog = dict(q.lastProgress)
                duration_ms = 0
                if "durationMs" in prog and isinstance(prog["durationMs"], dict):
                    duration_ms = prog["durationMs"].get("triggerExecution", 0)
                elif "batchDuration" in prog:
                    duration_ms = prog["batchDuration"]
                prog["batchDuration"] = duration_ms
                metrics[name] = prog
            else:
                metrics[name] = {
                    "id": str(q.id),
                    "name": name,
                    "inputRowsPerSecond": 0.0,
                    "processedRowsPerSecond": 0.0,
                    "batchDuration": 0,
                    "batchId": 0,
                }

        total_in = sum(
            v.get("inputRowsPerSecond", 0.0) for v in metrics.values() if isinstance(v, dict)
        )
        total_proc = sum(
            v.get("processedRowsPerSecond", 0.0) for v in metrics.values() if isinstance(v, dict)
        )
        avg_dur = sum(
            v.get("batchDuration", 0.0) for v in metrics.values() if isinstance(v, dict)
        ) / max(len(metrics), 1)
        metrics["inputRate"] = round(total_in, 2)
        metrics["procRate"] = round(total_proc, 2)
        metrics["duration"] = round(avg_dur, 2)

        write_atomic_metrics(metrics)
        time.sleep(2)
except (KeyboardInterrupt, SystemExit):
    print("Stopping streams gracefully...")
    try:
        inv_query.stop()
        sales_query.stop()
    except Exception as exc:
        print(f"[WARN] Error stopping streaming queries cleanly: {exc}")
    write_atomic_metrics(
        {
            "inventory": {
                "inputRowsPerSecond": 0.0,
                "processedRowsPerSecond": 0.0,
                "batchDuration": 0,
            },
            "sales": {"inputRowsPerSecond": 0.0, "processedRowsPerSecond": 0.0, "batchDuration": 0},
            "inputRate": 0.0,
            "procRate": 0.0,
            "duration": 0.0,
        }
    )
