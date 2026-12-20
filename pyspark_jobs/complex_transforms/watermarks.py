import os
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

LOOKBACK_MINUTES = int(os.getenv("MART_WATERMARK_LOOKBACK_MINUTES", "15"))


def ensure_marts_namespace_and_watermarks(
    spark: SparkSession,
) -> None:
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


def get_watermark(
    spark: SparkSession,
    pipeline_name: str,
) -> datetime | None:
    row = (
        spark.table("nessie.marts._pipeline_watermarks")
        .filter(col("pipeline_name") == pipeline_name)
        .select("last_watermark")
        .first()
    )
    return row["last_watermark"] if row else None


def advance_watermark(
    spark: SparkSession,
    pipeline_name: str,
    new_watermark,
) -> None:
    if new_watermark is None:
        return
    wm_lit = f"TIMESTAMP '{new_watermark.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
    spark.sql(
        f"""
        MERGE INTO nessie.marts._pipeline_watermarks t
        USING (
            SELECT
                '{pipeline_name}' AS pipeline_name,
                {wm_lit} AS last_watermark
            ) s
        ON t.pipeline_name = s.pipeline_name
        WHEN MATCHED THEN UPDATE SET
            last_watermark = s.last_watermark,
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            pipeline_name,
            last_watermark,
            updated_at
        )
        VALUES (
            s.pipeline_name,
            s.last_watermark,
            current_timestamp()
        )
        """
    )
