"""Incremental Iceberg snapshot-ID & timestamp watermark state tracking."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from ..quality.dlq_router import DEFAULT_ICEBERG_TBLPROPERTIES

WATERMARKS_TABLE = "nessie.ops._pipeline_watermarks"


@dataclass(frozen=True)
class PipelineWatermark:
    pipeline_name: str
    last_snapshot_id: int | None
    last_watermark_ts: datetime | None


def ensure_watermarks_table(spark: SparkSession) -> str:
    spark.sql("CREATE NAMESPACE IF NOT EXISTS nessie.ops")
    spark.sql(
        f"""
        CREATE TABLE IF NOT EXISTS {WATERMARKS_TABLE} (
            pipeline_name STRING,
            last_snapshot_id BIGINT,
            last_watermark_ts TIMESTAMP,
            updated_at TIMESTAMP
        ) USING iceberg
        TBLPROPERTIES (
            {DEFAULT_ICEBERG_TBLPROPERTIES}
        )
        """
    )
    return WATERMARKS_TABLE


def get_watermark(spark: SparkSession, pipeline_name: str) -> PipelineWatermark | None:
    ensure_watermarks_table(spark)
    row = (
        spark.table(WATERMARKS_TABLE)
        .filter(col("pipeline_name") == pipeline_name)
        .select("pipeline_name", "last_snapshot_id", "last_watermark_ts")
        .first()
    )
    if not row:
        return None
    return PipelineWatermark(
        pipeline_name=row["pipeline_name"],
        last_snapshot_id=row["last_snapshot_id"],
        last_watermark_ts=row["last_watermark_ts"],
    )


def get_latest_iceberg_snapshot_id(spark: SparkSession, table: str) -> int | None:
    """Return the newest committed Iceberg snapshot_id for `table`, or None if empty."""
    if not spark.catalog.tableExists(table):
        return None
    row = spark.sql(
        f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1"
    ).first()
    return int(row["snapshot_id"]) if row else None


def advance_watermark(
    spark: SparkSession,
    pipeline_name: str,
    last_snapshot_id: int | None = None,
    last_watermark_ts: datetime | None = None,
) -> None:
    """Idempotently upsert incremental watermark state via Iceberg MERGE INTO."""
    ensure_watermarks_table(spark)
    snap_sql = str(int(last_snapshot_id)) if last_snapshot_id is not None else "CAST(NULL AS BIGINT)"
    ts_sql = (
        f"TIMESTAMP '{last_watermark_ts.strftime('%Y-%m-%d %H:%M:%S.%f')}'"
        if last_watermark_ts is not None
        else "CAST(NULL AS TIMESTAMP)"
    )
    safe_name = pipeline_name.replace("'", "''")

    spark.sql(
        f"""
        MERGE INTO {WATERMARKS_TABLE} t
        USING (
            SELECT
                '{safe_name}' AS pipeline_name,
                {snap_sql} AS last_snapshot_id,
                {ts_sql} AS last_watermark_ts
        ) s
        ON t.pipeline_name = s.pipeline_name
        WHEN MATCHED THEN UPDATE SET
            last_snapshot_id = COALESCE(s.last_snapshot_id, t.last_snapshot_id),
            last_watermark_ts = COALESCE(s.last_watermark_ts, t.last_watermark_ts),
            updated_at = current_timestamp()
        WHEN NOT MATCHED THEN INSERT (
            pipeline_name, last_snapshot_id, last_watermark_ts, updated_at
        ) VALUES (
            s.pipeline_name, s.last_snapshot_id, s.last_watermark_ts, current_timestamp()
        )
        """
    )
