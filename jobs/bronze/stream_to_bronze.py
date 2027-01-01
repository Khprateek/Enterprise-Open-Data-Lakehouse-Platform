"""
Unified Bronze Streaming Job (Single Spark JVM):
  - Kafka `events.ndc_catalog`       -> `nessie.bronze.raw_ndc_catalog`
  - Kafka `events.drug_disruptions`  -> `nessie.bronze.raw_disruptions`

Pure Medallion separation: Bronze lands raw Kafka payloads untouched with S3A WAL checkpoints
and dynamic backpressure (`MAX_OFFSETS_PER_TRIGGER=50000`).
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.config import LakehouseConfig, get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402

BRONZE_NDC_TABLE = "nessie.bronze.raw_ndc_catalog"
BRONZE_DISRUPTIONS_TABLE = "nessie.bronze.raw_disruptions"


def ensure_bronze_table(spark: SparkSession, table: str) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.bronze")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {table} (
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
    return table


def start_bronze_stream(
    spark: SparkSession,
    cfg: LakehouseConfig,
    topic: str,
    table: str,
    checkpoint_name: str,
    max_offsets: int,
):
    ensure_bronze_table(spark, table)
    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", cfg.kafka_starting_offsets)
        .option("failOnDataLoss", "false")
        .option("maxOffsetsPerTrigger", max_offsets)
        .load()
    )

    bronze_df = df.select(
        col("key").cast("string").alias("kafka_key"),
        col("value").cast("string").alias("raw_payload"),
        col("topic"),
        col("partition"),
        col("offset"),
        col("timestamp").alias("kafka_timestamp"),
        current_timestamp().alias("ingested_at"),
    )

    def write_batch(batch_df, _batch_id):
        if not batch_df.isEmpty():
            batch_df.coalesce(4).write.format("iceberg").mode("append").save(table)

    chkpt = f"{cfg.checkpoint_base_dir.rstrip('/')}/{checkpoint_name}"
    print(f"[BRONZE] Streaming {topic} -> {table} (WAL checkpoint: {chkpt})")
    return (
        bronze_df.writeStream.trigger(processingTime="5 seconds")
        .option("checkpointLocation", chkpt)
        .foreachBatch(write_batch)
        .start()
    )


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_config(env=env)
    max_offsets = int(os.getenv("MAX_OFFSETS_PER_TRIGGER", "50000"))

    spark = get_spark_session(env=env, app_name="Bronze-Unified-Kafka-Stream")
    spark.sparkContext.setLogLevel("WARN")
    queries = []
    try:
        queries.append(
            start_bronze_stream(
                spark, cfg, cfg.kafka_ndc_topic, BRONZE_NDC_TABLE, "bronze_raw_ndc_v1", max_offsets
            )
        )
        queries.append(
            start_bronze_stream(
                spark,
                cfg,
                cfg.kafka_disruptions_topic,
                BRONZE_DISRUPTIONS_TABLE,
                "bronze_raw_disruptions_v1",
                max_offsets,
            )
        )
        print("[BRONZE] Both Kafka -> Bronze streams running in one Spark session.")
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n[BRONZE] Stopping streams gracefully...")
    finally:
        for q in queries:
            if q.isActive:
                q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
