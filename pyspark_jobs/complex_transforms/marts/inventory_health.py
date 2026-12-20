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


def run_inventory_health_transforms(spark: SparkSession) -> None:
    """Build Gold-tier Inventory Health & Optimization Mart."""
    ensure_marts_namespace_and_watermarks(spark)
    source_table = resolve_source_table(
        spark, ["nessie.inventory.structured_events", "nessie.inventory.raw_events"]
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
    watermark = get_watermark(spark, pipeline_name)
    incr_df, full_df = load_normalized_events(
        spark, "inventory", source_table, watermark, LOOKBACK_MINUTES
    )

    if incr_df.isEmpty():
        print("ℹ️ No new/updated inventory events since last watermark. Skipping MERGE.")
        return

    max_proc_ts = incr_df.agg(spark_max("processing_ts").alias("m")).first()["m"]
    min_affected_row = incr_df.selectExpr("MIN(CAST(timestamp AS DATE)) AS min_d").first()
    min_affected_date = min_affected_row["min_d"] if min_affected_row else None
    if min_affected_date is None:
        advance_watermark(spark, pipeline_name, max_proc_ts)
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

    advance_watermark(spark, pipeline_name, max_proc_ts)
    print(
        f"✅ Successfully updated nessie.marts.fact_inventory_health (from {min_affected_date} forward)."
    )
