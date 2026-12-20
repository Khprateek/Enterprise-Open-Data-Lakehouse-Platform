from datetime import timedelta

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, lit
from pyspark.sql.functions import max as spark_max

from ..normalization import load_normalized_events, resolve_source_table
from ..watermarks import (
    LOOKBACK_MINUTES,
    advance_watermark,
    ensure_marts_namespace_and_watermarks,
    get_watermark,
)


def run_sales_transforms(spark: SparkSession) -> None:
    ensure_marts_namespace_and_watermarks(spark)
    source_table = resolve_source_table(
        spark, ["nessie.sales.structured_events", "nessie.sales.raw_events"]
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
    watermark = get_watermark(spark, pipeline_name)
    incr_df, full_df = load_normalized_events(
        spark, "sales", source_table, watermark, LOOKBACK_MINUTES
    )

    if incr_df.isEmpty():
        print("No new/updated sales events since last watermark. Skipping MERGE.")
        return

    max_proc_ts = incr_df.agg(spark_max("processing_ts").alias("m")).first()["m"]
    affected_dates = [
        r["d"]
        for r in incr_df.select(col("timestamp").cast("date").alias("d")).distinct().collect()
        if r["d"] is not None
    ]
    if not affected_dates:
        advance_watermark(spark, pipeline_name, max_proc_ts)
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

    advance_watermark(spark, pipeline_name, max_proc_ts)
    print(
        f"✅ Successfully updated nessie.marts.fact_sales_summary ({len(affected_dates)} date partition(s))."
    )
