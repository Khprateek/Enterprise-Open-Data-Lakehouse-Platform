"""
pyspark_env_config.py
=====================
Centralised environment configuration for the Open Data Lakehouse platform.
Reads environment variables (or falls back to defaults) for Kafka, Spark,
Iceberg, Nessie, LocalStack S3 / S3-compatible storage, and Trino.

Usage:
    from pyspark_jobs.utils.pyspark_env_config import LakehouseEnvConfig, get_lakehouse_config

    config = get_lakehouse_config()
    print(config.nessie_uri)
    print(config.s3_endpoint)
"""

import os
from dataclasses import dataclass, field


def resolve_spark_env(default: str = "local") -> str:
    """Resolve Spark execution mode from SPARK_ENV or container environment."""
    env = os.getenv("SPARK_ENV")
    if env:
        return env
    return "cluster" if os.path.exists("/.dockerenv") else default


@dataclass
class LakehouseEnvConfig:
    """Configuration settings for the Enterprise Open Data Lakehouse."""

    # ── Execution Environment ─────────────────────────────────────────────────
    env: str = "local"
    """Spark execution environment: 'local' (host) | 'cluster' (Docker Spark)"""

    # ── Kafka Streaming Broker ────────────────────────────────────────────────
    kafka_bootstrap_servers: str = "localhost:29092"
    """Kafka bootstrap servers for streaming producer and consumer."""
    kafka_sales_topic: str = "sales_events"
    kafka_inventory_topic: str = "inventory_events"
    kafka_starting_offsets: str = "earliest"

    # ── Catalog & Metadata (Project Nessie) ───────────────────────────────────
    nessie_uri: str = "http://localhost:19120/api/v1"
    """Nessie REST API endpoint for Iceberg catalog metadata."""
    nessie_ref: str = "main"
    """Nessie branch reference (e.g., 'main')."""

    # ── Storage Layer (LocalStack S3 / S3-Compatible Object Storage) ──────────
    s3_endpoint: str = "http://localhost:4566"
    """S3-compatible object storage endpoint."""
    s3_warehouse: str = "s3://warehouse"
    """Root warehouse directory for Iceberg table Parquet files."""
    checkpoint_base_dir: str = "s3a://checkpoints"
    """Base URI for Spark Structured Streaming WAL checkpoints."""
    aws_access_key_id: str = "test"
    aws_secret_access_key: str = "test"
    aws_region: str = "us-east-1"

    # ── Trino Distributed SQL Engine ──────────────────────────────────────────
    trino_host: str = "localhost"
    trino_port: int = 8080
    trino_user: str = "admin"
    trino_catalog: str = "iceberg"

    # ── PySpark Tuning ────────────────────────────────────────────────────────
    spark_driver_memory: str = "4g"
    spark_executor_memory: str = "4g"
    spark_shuffle_partitions: int = 8
    extra_spark_conf: dict = field(default_factory=dict)


def get_lakehouse_config(env: str | None = None) -> LakehouseEnvConfig:
    """
    Build a LakehouseEnvConfig from environment variables.
    Precedence: explicit env argument / environment variable -> environment-aware default.
    """
    resolved_env = env or resolve_spark_env()
    is_docker = resolved_env == "cluster" or os.path.exists("/.dockerenv")
    default_nessie_host = "nessie" if is_docker else "localhost"
    default_s3_host = "s3" if is_docker else "localhost"
    default_kafka_servers = "kafka:9092" if is_docker else "localhost:29092"

    return LakehouseEnvConfig(
        env=resolved_env,
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", default_kafka_servers),
        kafka_sales_topic=os.getenv("KAFKA_SALES_TOPIC", "sales_events"),
        kafka_inventory_topic=os.getenv("KAFKA_INVENTORY_TOPIC", "inventory_events"),
        kafka_starting_offsets=os.getenv("KAFKA_STARTING_OFFSETS", "earliest"),
        nessie_uri=os.getenv("NESSIE_URI", f"http://{default_nessie_host}:19120/api/v1"),
        nessie_ref=os.getenv("NESSIE_REF", "main"),
        s3_endpoint=os.getenv("S3_ENDPOINT", f"http://{default_s3_host}:4566"),
        s3_warehouse=os.getenv("S3_WAREHOUSE", "s3://warehouse"),
        checkpoint_base_dir=os.getenv("CHECKPOINT_BASE_DIR", "s3a://checkpoints"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        trino_host=os.getenv("TRINO_HOST", "localhost"),
        trino_port=int(os.getenv("TRINO_PORT", "8080")),
        trino_user=os.getenv("TRINO_USER", "admin"),
        trino_catalog=os.getenv("TRINO_CATALOG", "iceberg"),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "4g"),
        spark_executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "4g"),
        spark_shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
    )


# Backward-compatibility alias
PySparkEnvConfig = LakehouseEnvConfig
get_pyspark_config = get_lakehouse_config
