import json
import os
import sys
import time
from pathlib import Path

from pyspark.sql.functions import col, current_timestamp
from pyspark.storagelevel import StorageLevel

_JOB_ROOT = Path(__file__).resolve().parent.parent
if str(_JOB_ROOT) not in sys.path:
    sys.path.insert(0, str(_JOB_ROOT))

from complex_transforms.normalization import (  # noqa: E402
    ensure_domain_tables,
    parse_and_classify_raw_df,
    project_dlq_output,
    project_silver_output,
)
from complex_transforms.schemas import (  # noqa: E402
    INVENTORY_RAW_SCHEMA,
    SALES_RAW_SCHEMA,
)
from utils.pyspark_env_config import (  # noqa: E402
    LakehouseEnvConfig,
    get_lakehouse_config,
    load_project_env,
    resolve_spark_env,
)
from utils.spark_session import get_spark_session  # noqa: E402


def write_atomic_metrics(metrics_file: str, data: dict) -> None:
    try:
        temp_file = f"{metrics_file}.tmp"
        with open(temp_file, "w", encoding="utf-8") as f:
            json.dump(data, f)
        os.replace(temp_file, metrics_file)
    except Exception as exc:
        print(f"[WARN] Failed writing atomic metrics file {metrics_file}: {exc}")


def start_stream(spark, cfg: LakehouseEnvConfig, topic: str, domain: str, schema):
    raw_table = f"nessie.{domain}.raw_events"
    silver_table = f"nessie.{domain}.structured_events"
    dlq_table = f"nessie.{domain}.dlq_events"
    max_offsets = int(os.environ.get("MAX_OFFSETS_PER_TRIGGER", "50000"))

    print(f"Streaming {topic} -> Bronze: {raw_table} | Silver: {silver_table} | DLQ: {dlq_table}...")

    df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", cfg.kafka_bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", cfg.kafka_starting_offsets)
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

    def process_micro_batch(batch_df, _batch_id):
        if batch_df.isEmpty():
            return

        batch_df.persist(StorageLevel.MEMORY_AND_DISK)
        classified_df = None

        try:
            # 1. Bronze: save raw Kafka payload untouched for replay & downstream audits
            batch_df.coalesce(4).write.format("iceberg").mode("append").save(raw_table)

            # 2. Parse JSON once in PERMISSIVE mode and evaluate shared validation rules
            classified_df = parse_and_classify_raw_df(batch_df, domain, schema=schema).persist(
                StorageLevel.MEMORY_AND_DISK
            )
            valid_df = classified_df.filter(col("error_reason").isNull())
            dlq_df = classified_df.filter(col("error_reason").isNotNull())

            # 3. Silver: write clean, typed columns
            if not valid_df.isEmpty():
                valid_output = project_silver_output(valid_df, domain)
                valid_output.coalesce(4).write.format("iceberg").mode("append").save(silver_table)

            # 4. DLQ: quarantine bad rows without crashing the stream
            if not dlq_df.isEmpty():
                dlq_output = project_dlq_output(dlq_df)
                dlq_output.coalesce(1).write.format("iceberg").mode("append").save(dlq_table)
        finally:
            if classified_df is not None:
                classified_df.unpersist()
            batch_df.unpersist()

    chkpt_base = cfg.checkpoint_base_dir.rstrip("/")
    chkpt_path = f"{chkpt_base}/v3_iceberg_{domain}_unified_chkpt"

    return (
        raw_df.writeStream.trigger(processingTime="5 seconds")
        .option("checkpointLocation", chkpt_path)
        .foreachBatch(process_micro_batch)
        .start()
    )


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_lakehouse_config(env=env)
    spark = get_spark_session(env=env, app_name="Iceberg-Streaming-Pipeline")
    spark.sparkContext.setLogLevel("WARN")
    print("Spark Session Created. Iceberg Nessie Catalog Initialized.")

    inv_query = None
    sales_query = None
    metrics_file = os.environ.get("STREAM_METRICS_PATH", str(_JOB_ROOT / "metrics_iceberg.json"))

    try:
        print("Initializing Iceberg Namespaces and Tables...")
        ensure_domain_tables(spark, "inventory")
        ensure_domain_tables(spark, "sales")

        inv_query = start_stream(
            spark, cfg, cfg.kafka_inventory_topic, "inventory", INVENTORY_RAW_SCHEMA
        )
        sales_query = start_stream(
            spark, cfg, cfg.kafka_sales_topic, "sales", SALES_RAW_SCHEMA
        )

        print("Both streams are running! Metrics reporting active.")

        write_atomic_metrics(
            metrics_file,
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
            },
        )

        while True:
            metrics = {}
            for q, name in [(inv_query, "inventory"), (sales_query, "sales")]:
                if q.exception():
                    print(f"[CRITICAL] Stream failed: {q.exception()}")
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
                v.get("processedRowsPerSecond", 0.0)
                for v in metrics.values()
                if isinstance(v, dict)
            )
            avg_dur = sum(
                v.get("batchDuration", 0.0) for v in metrics.values() if isinstance(v, dict)
            ) / max(len(metrics), 1)
            metrics["inputRate"] = round(total_in, 2)
            metrics["procRate"] = round(total_proc, 2)
            metrics["duration"] = round(avg_dur, 2)

            write_atomic_metrics(metrics_file, metrics)
            time.sleep(2)
    except (KeyboardInterrupt, SystemExit):
        print("Stopping streams gracefully...")
    finally:
        for query in (inv_query, sales_query):
            if query is not None and query.isActive:
                try:
                    query.stop()
                except Exception as exc:
                    print(f"[WARN] Error stopping streaming query cleanly: {exc}")
        write_atomic_metrics(
            metrics_file,
            {
                "inventory": {
                    "inputRowsPerSecond": 0.0,
                    "processedRowsPerSecond": 0.0,
                    "batchDuration": 0,
                },
                "sales": {
                    "inputRowsPerSecond": 0.0,
                    "processedRowsPerSecond": 0.0,
                    "batchDuration": 0,
                },
                "inputRate": 0.0,
                "procRate": 0.0,
                "duration": 0.0,
            },
        )
        spark.stop()


if __name__ == "__main__":
    main()
