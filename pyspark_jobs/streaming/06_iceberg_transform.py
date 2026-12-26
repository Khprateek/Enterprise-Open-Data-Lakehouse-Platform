import sys
from pathlib import Path

from pyspark.sql import Window
from pyspark.sql.functions import col, row_number, when
from pyspark.sql.functions import max as spark_max
from pyspark.sql.functions import min as spark_min
from pyspark.sql.functions import sum as _spark_sum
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


def start_transform(spark, cfg: LakehouseEnvConfig, domain: str, schema):
    source_table = f"{domain}.raw_events"
    target_table = f"{domain}.structured_events"
    dlq_table = f"{domain}.dlq_events"
    print(f"Routing Stream: {source_table} -> Valid: {target_table} | DLQ: {dlq_table}...")

    df = spark.readStream.format("iceberg").load(f"nessie.{source_table}")

    def process_micro_batch(batch_df, batch_id):
        if batch_df.isEmpty():
            return

        classified_df = parse_and_classify_raw_df(batch_df, domain, schema=schema).persist(
            StorageLevel.MEMORY_AND_DISK
        )

        try:
            stats = classified_df.agg(
                _spark_sum(when(col("error_reason").isNull(), 1).otherwise(0)).alias("valid_cnt"),
                _spark_sum(when(col("error_reason").isNotNull(), 1).otherwise(0)).alias("dlq_cnt"),
                spark_min(col("d.timestamp").cast("timestamp")).alias("min_ts"),
                spark_max(col("d.timestamp").cast("timestamp")).alias("max_ts"),
                spark_min(col("ingested_at")).alias("min_ing"),
                spark_max(col("ingested_at")).alias("max_ing"),
            ).first()

            # Write valid records to Silver structured table (deduped within batch and vs existing)
            if stats["valid_cnt"]:
                valid_df = classified_df.filter(col("error_reason").isNull())
                valid_output = project_silver_output(valid_df, domain)

                dedup_window = Window.partitionBy("event_id").orderBy(
                    col("timestamp").desc(), col("ingested_at").desc()
                )
                batch_deduped = (
                    valid_output.withColumn("_rn", row_number().over(dedup_window))
                    .filter(col("_rn") == 1)
                    .drop("_rn")
                )

                existing_tbl = spark.table(f"nessie.{target_table}")
                if stats["min_ts"] is not None and stats["max_ts"] is not None:
                    existing_tbl = existing_tbl.filter(
                        (col("timestamp") >= stats["min_ts"])
                        & (col("timestamp") <= stats["max_ts"])
                    )

                new_valid = batch_deduped.join(
                    existing_tbl.select("event_id"), on="event_id", how="left_anti"
                )
                if not new_valid.isEmpty():
                    new_valid.coalesce(4).write.format("iceberg").mode("append").save(
                        f"nessie.{target_table}"
                    )

            # Write corrupt / invalid records to DLQ table (deduped by Kafka coordinates)
            if stats["dlq_cnt"]:
                dlq_df = classified_df.filter(col("error_reason").isNotNull())
                dlq_output = project_dlq_output(dlq_df).dropDuplicates(
                    ["topic", "partition", "offset"]
                )

                existing_dlq = spark.table(f"nessie.{dlq_table}")
                if stats["min_ing"] is not None and stats["max_ing"] is not None:
                    existing_dlq = existing_dlq.filter(
                        (col("ingested_at") >= stats["min_ing"])
                        & (col("ingested_at") <= stats["max_ing"])
                    )

                new_dlq = dlq_output.join(
                    existing_dlq.select("topic", "partition", "offset"),
                    on=["topic", "partition", "offset"],
                    how="left_anti",
                )

                if not new_dlq.isEmpty():
                    print(
                        f"  [DLQ ALERT] Batch {batch_id}: Quarantining new bad record(s) -> nessie.{dlq_table}"
                    )
                    new_dlq.coalesce(2).write.format("iceberg").mode("append").save(
                        f"nessie.{dlq_table}"
                    )
        finally:
            classified_df.unpersist()

    chkpt_base = cfg.checkpoint_base_dir.rstrip("/")
    chkpt_path = f"{chkpt_base}/v2_transform_{target_table.replace('.', '_')}_chkpt"

    return (
        df.writeStream.trigger(availableNow=True)
        .option("checkpointLocation", chkpt_path)
        .foreachBatch(process_micro_batch)
        .start()
    )


def main() -> None:
    load_project_env()
    env = resolve_spark_env()
    cfg = get_lakehouse_config(env=env)
    spark = get_spark_session(env=env, app_name="Iceberg-Transform-Pipeline")
    spark.sparkContext.setLogLevel("WARN")

    try:
        ensure_domain_tables(spark, "inventory")
        ensure_domain_tables(spark, "sales")

        inv_query = start_transform(spark, cfg, "inventory", INVENTORY_RAW_SCHEMA)
        sales_query = start_transform(spark, cfg, "sales", SALES_RAW_SCHEMA)

        print("Running incremental Bronze -> Silver backfill (availableNow=True)...")
        inv_query.awaitTermination()
        sales_query.awaitTermination()
        print("Backfill complete.")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
