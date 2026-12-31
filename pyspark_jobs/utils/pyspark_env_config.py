"""
pyspark_env_config.py
=====================
Centralised environment configuration for the Enterprise Open Data Lakehouse Platform.
Reads environment variables (or falls back to defaults) for Apache Kafka, Spark,
Iceberg, Nessie, SeaweedFS / Cloudflare R2 (S3-compatible storage), and Trino.

Usage:
    from pyspark_jobs.utils.pyspark_env_config import LakehouseEnvConfig, get_lakehouse_config

    config = get_lakehouse_config()
    print(config.nessie_uri)
    print(config.s3_endpoint)
"""

import os
import platform
import sys
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent


def load_project_env(env_path: Path | None = None) -> bool:
    """Load `.env` from the repository root without overriding explicit env vars."""
    target = env_path or (PROJECT_ROOT / ".env")
    if not target.is_file():
        return False
    try:
        from dotenv import load_dotenv
    except ImportError:
        return False
    return bool(load_dotenv(dotenv_path=target, override=False))


def configure_windows_spark_env(set_python: bool = False) -> str | None:
    """
    Configure Windows-specific Hadoop winutils (`HADOOP_HOME`) and optional
    PySpark Python executable short-path overrides to avoid space-in-path issues.
    """
    if platform.system() != "Windows":
        return os.environ.get("HADOOP_HOME")

    if not os.environ.get("HADOOP_HOME"):
        winutils_dir = PROJECT_ROOT / "conf" / "spark" / "winutils" / "hadoop-3.3.6"
        if winutils_dir.is_dir():
            os.environ["HADOOP_HOME"] = str(winutils_dir)

    if set_python:
        python_exe = sys.executable
        if " " in python_exe:
            try:
                import ctypes

                buf = ctypes.create_unicode_buffer(512)
                if (
                    ctypes.windll.kernel32.GetShortPathNameW(python_exe, buf, 512)
                    and buf.value
                    and os.path.exists(buf.value)
                ):
                    python_exe = buf.value
            except Exception:
                pass
        os.environ.setdefault("PYSPARK_PYTHON", python_exe)
        os.environ.setdefault("PYSPARK_DRIVER_PYTHON", python_exe)

    return os.environ.get("HADOOP_HOME")


def resolve_spark_env(default: str = "local") -> str:
    """Resolve Spark execution mode from SPARK_ENV or container environment."""
    env = os.getenv("SPARK_ENV")
    if env:
        return env
    return "cluster" if os.path.exists("/.dockerenv") else default


@dataclass
class LakehouseEnvConfig:
    """Configuration settings for the Enterprise Open Data Lakehouse Platform."""

    # ── Execution Environment ─────────────────────────────────────────────────
    env: str = "local"
    """Spark execution environment: 'local' (host) | 'cluster' (Docker Spark)"""

    # ── Streaming Broker (Apache Kafka — KRaft Mode) ─────────────────────────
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

    # ── Storage Layer (SeaweedFS S3 / Cloudflare R2 Parity) ──────────────────
    s3_endpoint: str = "http://localhost:8333"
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
        s3_endpoint=os.getenv("S3_ENDPOINT", f"http://{default_s3_host}:8333"),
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
