"""
Config-Driven Unified Bronze Streaming Job (Single Spark JVM):
Streams all 5 Kafka ingestion topics into immutable Iceberg Bronze tables with
S3A Write-Ahead Log checkpoints and dynamic backpressure (`MAX_OFFSETS_PER_TRIGGER`).
"""

from __future__ import annotations

import os
import sys
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, current_timestamp

sys.path.insert(0, str(Path(__file__).resolve().parents[2] / "src"))

from lakehouse.config import LakehouseConfig, get_config, load_project_env, resolve_spark_env  # noqa: E402
from lakehouse.quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES  # noqa: E402
from lakehouse.spark import get_spark_session  # noqa: E402


@dataclass(frozen=True)
class BronzeStreamSpec:
    config_attr: str
    table: str
    checkpoint_name: str


BRONZE_STREAMS: tuple[BronzeStreamSpec, ...] = (
    BronzeStreamSpec("kafka_ndc_topic", "nessie.bronze.raw_ndc_catalog", "bronze_raw_ndc_v1"),
    BronzeStreamSpec(
        "kafka_disruptions_topic",
        "nessie.bronze.raw_disruptions",
        "bronze_raw_disruptions_v1",
    ),
    BronzeStreamSpec("kafka_faers_topic", "nessie.bronze.raw_faers_safety", "bronze_raw_faers_v1"),
    BronzeStreamSpec(
        "kafka_nadac_topic", "nessie.bronze.raw_nadac_pricing", "bronze_raw_nadac_v1"
    ),
    BronzeStreamSpec("kafka_rxnorm_topic", "nessie.bronze.raw_rxnorm_map", "bronze_raw_rxnorm_v1"),
)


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
    spec: BronzeStreamSpec,
    max_offsets: int,
):
    topic = getattr(cfg, spec.config_attr)
    ensure_bronze_table(spark, spec.table)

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
            batch_df.coalesce(4).write.format("iceberg").mode("append").save(spec.table)

    chkpt = f"{cfg.checkpoint_base_dir.rstrip('/')}/{spec.checkpoint_name}"
    print(f"[BRONZE] Streaming {topic} -> {spec.table} (WAL checkpoint: {chkpt})")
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
        for spec in BRONZE_STREAMS:
            queries.append(start_bronze_stream(spark, cfg, spec, max_offsets))
        print(f"[BRONZE] All {len(queries)} Kafka -> Bronze streams running in 1 Spark JVM.")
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
