"""Centralized configuration loader for local, Docker, SeaweedFS, and Cloudflare R2 parity."""

from __future__ import annotations

import os
import platform
import sys
from dataclasses import dataclass
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent.parent
CONTRACTS_DIR = PROJECT_ROOT / "contracts"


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
    """Auto-configure HADOOP_HOME (winutils) on Windows for local Spark unit tests."""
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
    env = os.getenv("SPARK_ENV")
    if env:
        return env
    return "cluster" if os.path.exists("/.dockerenv") else default


@dataclass(frozen=True)
class LakehouseConfig:
    env: str
    # Kafka Topics
    kafka_bootstrap_servers: str
    kafka_ndc_topic: str
    kafka_disruptions_topic: str
    kafka_faers_topic: str
    kafka_nadac_topic: str
    kafka_rxnorm_topic: str
    kafka_starting_offsets: str
    # Nessie + Iceberg
    nessie_uri: str
    nessie_ref: str
    # S3 (SeaweedFS / R2 / AWS)
    s3_endpoint: str
    s3_warehouse: str
    checkpoint_base_dir: str
    aws_access_key_id: str
    aws_secret_access_key: str
    aws_region: str
    # Governance & APIs
    pii_token_salt: str
    openfda_api_key: str
    # Spark
    spark_driver_memory: str
    spark_executor_memory: str
    spark_shuffle_partitions: int


def get_config(env: str | None = None) -> LakehouseConfig:
    """Resolve environment-aware config with explicit env var precedence."""
    resolved_env = env or resolve_spark_env()
    is_docker = resolved_env == "cluster" or os.path.exists("/.dockerenv")

    default_kafka = "kafka:9092" if is_docker else "localhost:29092"
    default_nessie = "http://nessie:19120/api/v1" if is_docker else "http://localhost:19120/api/v1"
    default_s3 = "http://s3:8333" if is_docker else "http://localhost:8333"

    return LakehouseConfig(
        env=resolved_env,
        kafka_bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", default_kafka),
        kafka_ndc_topic=os.getenv("KAFKA_NDC_TOPIC", "events.ndc_catalog"),
        kafka_disruptions_topic=os.getenv("KAFKA_DISRUPTIONS_TOPIC", "events.drug_disruptions"),
        kafka_faers_topic=os.getenv("KAFKA_FAERS_TOPIC", "events.faers_safety"),
        kafka_nadac_topic=os.getenv("KAFKA_NADAC_TOPIC", "events.nadac_pricing"),
        kafka_rxnorm_topic=os.getenv("KAFKA_RXNORM_TOPIC", "events.rxnorm_map"),
        kafka_starting_offsets=os.getenv("KAFKA_STARTING_OFFSETS", "earliest"),
        nessie_uri=os.getenv("NESSIE_URI", default_nessie),
        nessie_ref=os.getenv("NESSIE_REF", "main"),
        s3_endpoint=os.getenv("S3_ENDPOINT", default_s3),
        s3_warehouse=os.getenv("S3_WAREHOUSE", "s3://warehouse"),
        checkpoint_base_dir=os.getenv("CHECKPOINT_BASE_DIR", "s3a://checkpoints"),
        aws_access_key_id=os.getenv("AWS_ACCESS_KEY_ID", "test"),
        aws_secret_access_key=os.getenv("AWS_SECRET_ACCESS_KEY", "test"),
        aws_region=os.getenv("AWS_REGION", "us-east-1"),
        pii_token_salt=os.getenv("PII_TOKEN_SALT", "dev-local-hmac-salt-change-in-prod"),
        openfda_api_key=os.getenv("OPENFDA_API_KEY", ""),
        spark_driver_memory=os.getenv("SPARK_DRIVER_MEMORY", "2g"),
        spark_executor_memory=os.getenv("SPARK_EXECUTOR_MEMORY", "2g"),
        spark_shuffle_partitions=int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "8")),
    )
