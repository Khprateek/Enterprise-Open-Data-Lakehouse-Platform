import os
import sys
from datetime import timedelta
from pathlib import Path

from pyspark.errors import AnalysisException
from pyspark.sql.functions import col, current_timestamp, from_json, lit, when
from pyspark.sql.functions import max as spark_max
from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType
from pyspark.storagelevel import StorageLevel

# Centralized SparkSession factory resolution (supports host local and Docker container environments)
try:
    from pyspark_jobs.utils.spark_session import get_spark_session
except ImportError:
    current_dir = Path(__file__).resolve().parent
    work_dir = current_dir.parent
    if str(work_dir) not in sys.path:
        sys.path.insert(0, str(work_dir))
    from utils.spark_session import get_spark_session

env = os.getenv("SPARK_ENV", "cluster" if os.path.exists("/.dockerenv") else "local")
spark = get_spark_session(env=env, app_name="Iceberg-Batch-Transform")
spark.sparkContext.setLogLevel("WARN")
print(f"✅ Spark Session Initialized via Shared Factory (env={env}). Iceberg & ZSTD Enabled.")

LOOKBACK_MINUTES = int(os.getenv("MART_WATERMARK_LOOKBACK_MINUTES", "15"))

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


def _ensure_marts_namespace_and_watermarks() -> None:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.marts")
    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.marts._pipeline_watermarks (
            pipeline_name STRING,
            last_watermark TIMESTAMP,
            updated_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'zstd',
            'write.parquet.compression-level' = '7'
        )
        """
    )


def _get_watermark(pipeline_name: str):
    row = (
        spark.table("nessie.marts._pipeline_watermarks")
        .filter(col("pipeline_name") == pipeline_name)
        .select("last_watermark")
        .first()
    )
    return row["last_watermark"] if row else None


def _advance_watermark(pipeline_name: str, new_watermark) -> None:
    if new_watermark is None:
        return
    wm_lit = f"TIMESTAMP '{new_watermark.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    spark.sql(
        f"""
        MERGE INTO nessie.marts._pipeline_watermarks t
        USING (SELECT '{pipeline_name}' AS pipeline_name, {wm_lit} AS last_watermark) s
        ON t.pipeline_name = s.pipeline_name
        WHEN MATCHED THEN UPDATE SET
            last_watermark = s.last_watermark,
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (pipeline_name, last_watermark, updated_at)
        VALUES (s.pipeline_name, s.last_watermark, current_timestamp())
        """
    )


def _resolve_source_table(candidates: list[str]) -> str | None:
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


def _ensure_dlq_table(domain: str) -> str:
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


def _validation_error_expr(domain: str):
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


def _load_normalized_events(domain: str, source_table: str, watermark):
    """
    Normalize Silver or validated Bronze (quarantining invalid Bronze rows to DLQ) into
    (incremental_events_df, full_valid_events_df) with uniform TIMESTAMP & processing_ts.
    """
    if source_table.endswith(".structured_events"):
        full_df = spark.table(source_table).withColumn("processing_ts", col("transformed_at"))
        incr_df = full_df
        if watermark is not None:
            incr_df = full_df.filter(
                col("processing_ts") >= lit(watermark - timedelta(minutes=LOOKBACK_MINUTES))
            )
        return incr_df, full_df

    schema = SALES_RAW_SCHEMA if domain == "sales" else INVENTORY_RAW_SCHEMA
    error_expr = _validation_error_expr(domain)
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
            col("ingested_at") >= lit(watermark - timedelta(minutes=LOOKBACK_MINUTES))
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
        dlq_table = _ensure_dlq_table(domain)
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


def run_sales_transforms() -> None:
    _ensure_marts_namespace_and_watermarks()
    source_table = _resolve_source_table(
        ["nessie.sales.structured_events", "nessie.sales.raw_events"]
    )
    if not source_table:
        print("⚠️ Source sales tables do not exist yet. Skipping sales transform.")
        return

    print(f"📥 Using source table for sales transform: {source_table}")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.marts.fact_sales_summary (
            event_date DATE,
            product_id STRING,
            total_revenue DOUBLE,
            total_units_sold BIGINT,
            transaction_count BIGINT,
            avg_order_value DOUBLE
        ) USING iceberg
        PARTITIONED BY (event_date)
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'zstd',
            'write.parquet.compression-level' = '7'
        )
        """
    )

    pipeline_name = "fact_sales_summary"
    watermark = _get_watermark(pipeline_name)
    incr_df, full_df = _load_normalized_events("sales", source_table, watermark)

    if incr_df.isEmpty():
        print("ℹ️ No new/updated sales events since last watermark. Skipping MERGE.")
        return

    max_proc_ts = incr_df.agg(spark_max("processing_ts").alias("m")).first()["m"]
    affected_dates = [
        r["d"]
        for r in incr_df.select(col("timestamp").cast("date").alias("d")).distinct().collect()
        if r["d"] is not None
    ]
    if not affected_dates:
        _advance_watermark(pipeline_name, max_proc_ts)
        return

    min_date, max_date = min(affected_dates), max(affected_dates)
    date_list_sql = ", ".join(f"DATE '{d.isoformat()}'" for d in sorted(affected_dates))

    scoped_df = full_df.filter(
        (col("timestamp") >= lit(min_date.isoformat()).cast("timestamp"))
        & (col("timestamp") < lit((max_date + timedelta(days=1)).isoformat()).cast("timestamp"))
        & col("timestamp").cast("date").isin(affected_dates)
    )
    scoped_df.createOrReplaceTempView("temp_scoped_sales")

    spark.sql(
        f"""
        MERGE INTO nessie.marts.fact_sales_summary t
        USING (
            SELECT
                CAST(timestamp AS DATE) AS event_date,
                product_id,
                ROUND(SUM(revenue), 2) AS total_revenue,
                SUM(units_sold) AS total_units_sold,
                COUNT(event_id) AS transaction_count,
                ROUND(AVG(revenue / NULLIF(units_sold, 0)), 2) AS avg_order_value
            FROM (
                SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY timestamp DESC) AS rn
                FROM temp_scoped_sales
            )
            WHERE rn = 1
            GROUP BY 1, 2
        ) s
        ON t.event_date IN ({date_list_sql})
           AND t.product_id = s.product_id
           AND t.event_date = s.event_date
        WHEN MATCHED THEN UPDATE SET
            total_revenue = s.total_revenue,
            total_units_sold = s.total_units_sold,
            transaction_count = s.transaction_count,
            avg_order_value = s.avg_order_value
        WHEN NOT MATCHED THEN INSERT (
            event_date, product_id, total_revenue, total_units_sold, transaction_count, avg_order_value
        ) VALUES (
            s.event_date, s.product_id, s.total_revenue, s.total_units_sold, s.transaction_count, s.avg_order_value
        )
        """
    )

    _advance_watermark(pipeline_name, max_proc_ts)
    print(
        f"✅ Successfully updated nessie.marts.fact_sales_summary ({len(affected_dates)} date partition(s))."
    )


def run_inventory_health_transforms() -> None:
    """Build Gold-tier Inventory Health & Optimization Mart."""
    _ensure_marts_namespace_and_watermarks()
    source_table = _resolve_source_table(
        ["nessie.inventory.structured_events", "nessie.inventory.raw_events"]
    )
    if not source_table:
        print("⚠️ Source inventory tables do not exist yet. Skipping inventory transform.")
        return

    print(f"📥 Using source table for inventory health transform: {source_table}")

    spark.sql(
        """
        CREATE TABLE IF NOT EXISTS nessie.marts.fact_inventory_health (
            snapshot_date DATE,
            warehouse_id STRING,
            product_id STRING,
            current_on_hand BIGINT,
            total_receipts BIGINT,
            total_picks BIGINT,
            daily_turnover_rate DOUBLE,
            days_of_supply DOUBLE,
            stockout_risk_status STRING
        ) USING iceberg
        PARTITIONED BY (snapshot_date)
        TBLPROPERTIES (
            'write.parquet.compression-codec' = 'zstd',
            'write.parquet.compression-level' = '7'
        )
        """
    )

    pipeline_name = "fact_inventory_health"
    watermark = _get_watermark(pipeline_name)
    incr_df, full_df = _load_normalized_events("inventory", source_table, watermark)

    if incr_df.isEmpty():
        print("ℹ️ No new/updated inventory events since last watermark. Skipping MERGE.")
        return

    max_proc_ts = incr_df.agg(spark_max("processing_ts").alias("m")).first()["m"]
    min_affected_row = incr_df.selectExpr("MIN(CAST(timestamp AS DATE)) AS min_d").first()
    min_affected_date = min_affected_row["min_d"] if min_affected_row else None
    if min_affected_date is None:
        _advance_watermark(pipeline_name, max_proc_ts)
        return

    window_start_date = min_affected_date - timedelta(days=6)
    scoped_df = full_df.filter(
        col("timestamp") >= lit(window_start_date.isoformat()).cast("timestamp")
    )
    scoped_df.createOrReplaceTempView("temp_scoped_inventory")

    min_date_sql = f"DATE '{min_affected_date.isoformat()}'"

    spark.sql(
        f"""
        MERGE INTO nessie.marts.fact_inventory_health t
        USING (
            WITH deduped AS (
                SELECT *
                FROM (
                    SELECT *, row_number() OVER (PARTITION BY event_id ORDER BY timestamp DESC) AS rn
                    FROM temp_scoped_inventory
                )
                WHERE rn = 1
            ),
            daily_movements AS (
                SELECT
                    CAST(timestamp AS DATE) AS snapshot_date,
                    warehouse_id,
                    product_id,
                    COALESCE(SUM(quantity_change), 0) AS daily_net_change,
                    COALESCE(SUM(CASE WHEN event_type = 'RECEIPT' THEN quantity_change ELSE 0 END), 0) AS total_receipts,
                    COALESCE(SUM(CASE WHEN event_type = 'PICK' THEN ABS(quantity_change) ELSE 0 END), 0) AS total_picks
                FROM deduped
                GROUP BY 1, 2, 3
            ),
            opening_balances AS (
                SELECT warehouse_id, product_id, current_on_hand AS opening_balance
                FROM (
                    SELECT
                        warehouse_id,
                        product_id,
                        current_on_hand,
                        row_number() OVER (
                            PARTITION BY warehouse_id, product_id
                            ORDER BY snapshot_date DESC
                        ) AS rn
                    FROM nessie.marts.fact_inventory_health
                    WHERE snapshot_date < {min_date_sql}
                )
                WHERE rn = 1
            ),
            with_windows AS (
                SELECT
                    d.snapshot_date,
                    d.warehouse_id,
                    d.product_id,
                    COALESCE(o.opening_balance, 0) + SUM(
                        CASE WHEN d.snapshot_date >= {min_date_sql} THEN d.daily_net_change ELSE 0 END
                    ) OVER (
                        PARTITION BY d.warehouse_id, d.product_id
                        ORDER BY d.snapshot_date
                        ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
                    ) AS current_on_hand,
                    d.total_receipts,
                    d.total_picks,
                    SUM(d.total_picks) OVER (
                        PARTITION BY d.warehouse_id, d.product_id
                        ORDER BY UNIX_DATE(d.snapshot_date)
                        RANGE BETWEEN 6 PRECEDING AND CURRENT ROW
                    ) / 7.0 AS avg_daily_demand_7d
                FROM daily_movements d
                LEFT JOIN opening_balances o
                    ON d.warehouse_id = o.warehouse_id AND d.product_id = o.product_id
            )
            SELECT
                snapshot_date,
                warehouse_id,
                product_id,
                current_on_hand,
                total_receipts,
                total_picks,
                ROUND(total_picks / NULLIF(GREATEST(current_on_hand, 1), 0), 4) AS daily_turnover_rate,
                ROUND(current_on_hand / NULLIF(avg_daily_demand_7d, 0), 1) AS days_of_supply,
                CASE
                    WHEN current_on_hand <= 10 THEN 'CRITICAL_STOCKOUT'
                    WHEN current_on_hand <= 50 THEN 'LOW_STOCK_WARNING'
                    ELSE 'OPTIMAL'
                END AS stockout_risk_status
            FROM with_windows
            WHERE snapshot_date >= {min_date_sql}
        ) s
        ON t.snapshot_date >= {min_date_sql}
           AND t.warehouse_id = s.warehouse_id
           AND t.product_id = s.product_id
           AND t.snapshot_date = s.snapshot_date
        WHEN MATCHED THEN UPDATE SET
            current_on_hand = s.current_on_hand,
            total_receipts = s.total_receipts,
            total_picks = s.total_picks,
            daily_turnover_rate = s.daily_turnover_rate,
            days_of_supply = s.days_of_supply,
            stockout_risk_status = s.stockout_risk_status
        WHEN NOT MATCHED THEN INSERT (
            snapshot_date, warehouse_id, product_id, current_on_hand, total_receipts,
            total_picks, daily_turnover_rate, days_of_supply, stockout_risk_status
        ) VALUES (
            s.snapshot_date, s.warehouse_id, s.product_id, s.current_on_hand, s.total_receipts,
            s.total_picks, s.daily_turnover_rate, s.days_of_supply, s.stockout_risk_status
        )
        """
    )

    _advance_watermark(pipeline_name, max_proc_ts)
    print(
        f"✅ Successfully updated nessie.marts.fact_inventory_health (from {min_affected_date} forward)."
    )


def run_transforms() -> None:
    run_sales_transforms()
    run_inventory_health_transforms()
    print("🎉 Lakehouse Batch Transforms Complete.")


if __name__ == "__main__":
    run_transforms()
