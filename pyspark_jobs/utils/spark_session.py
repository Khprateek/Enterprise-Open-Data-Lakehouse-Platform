"""
spark_session.py
================
Centralised SparkSession factory for the Enterprise Open Data Lakehouse.
Configures Apache Iceberg, Project Nessie catalog, and S3A / S3FileIO storage.

Usage:
    from pyspark_jobs.utils.spark_session import get_spark_session
    spark = get_spark_session(env="local")   # local development
    spark = get_spark_session(env="cluster") # Docker Spark cluster
"""

import logging
import os
import platform

from pyspark import SparkConf
from pyspark.sql import SparkSession

from .pyspark_env_config import get_lakehouse_config

logger = logging.getLogger(__name__)


def get_spark_session(
    env: str = "local",
    app_name: str = "EnterpriseLakehouseHub",
    extra_conf: dict | None = None,
) -> SparkSession:
    """
    Build and return a configured SparkSession for Apache Iceberg and Nessie.
    Args:
        env:        Execution environment: "local" (host machine) or "cluster" (containerized).
        app_name:   Application name shown in Spark UI.
        extra_conf: Additional Spark config key-value pairs.
    Returns:
        A fully-configured SparkSession ready for Iceberg ACID table operations.
    """
    if env not in {"local", "cluster"}:
        raise ValueError(f"Unsupported SPARK environment: {env}. Use 'local' or 'cluster'.")

    cfg = get_lakehouse_config(env=env)
    conf = SparkConf()
    conf.setAppName(app_name)

    # ── Master & Resource Settings ─────────────────────────────────────────────
    if env == "local":
        default_driver_mem = "4g"
        default_executor_mem = "4g"
        default_shuffle_partitions = "8"
        conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")

        # Auto-detect winutils HADOOP_HOME on Windows
        if platform.system() == "Windows" and not os.environ.get("HADOOP_HOME"):
            project_root = os.path.normpath(os.path.join(os.path.dirname(__file__), "..", ".."))
            winutils_dir = os.path.join(project_root, "conf", "spark", "winutils", "hadoop-3.3.6")
            if os.path.isdir(winutils_dir):
                os.environ["HADOOP_HOME"] = winutils_dir
                logger.info("Auto-set HADOOP_HOME = %s", winutils_dir)
    else:
        default_driver_mem = "2g"
        default_executor_mem = "2g"
        default_shuffle_partitions = "16"

    conf.set("spark.sql.adaptive.enabled", "true")

    # Apply resource defaults only when not already supplied by env vars or spark-submit
    def _set_if_needed(key: str, env_var: str | None, default: str) -> None:
        env_val = os.getenv(env_var) if env_var else None
        if env_val:
            conf.set(key, env_val)
        elif not conf.contains(key):
            conf.set(key, default)

    _set_if_needed("spark.driver.memory", "SPARK_DRIVER_MEMORY", default_driver_mem)
    _set_if_needed("spark.executor.memory", "SPARK_EXECUTOR_MEMORY", default_executor_mem)
    _set_if_needed(
        "spark.sql.shuffle.partitions",
        "SPARK_SHUFFLE_PARTITIONS",
        default_shuffle_partitions,
    )

    master_url = os.getenv("SPARK_MASTER_URL")
    if master_url:
        conf.setMaster(master_url)
        logger.info("Using explicitly configured Spark master: %s", master_url)
    elif env == "local" and not conf.contains("spark.master"):
        conf.setMaster("local[*]")
        logger.info("No SPARK_MASTER_URL or spark-submit master; defaulting local mode to local[*].")
    else:
        logger.info("No SPARK_MASTER_URL override. Using spark-submit/default master.")

    # ── Apache Iceberg & Nessie Catalog Configurations ─────────────────────────
    conf.set(
        "spark.sql.extensions",
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,"
        "org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
    )
    conf.set("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    conf.set("spark.sql.catalog.nessie.uri", cfg.nessie_uri)
    conf.set("spark.sql.catalog.nessie.ref", cfg.nessie_ref)
    conf.set("spark.sql.catalog.nessie.warehouse", cfg.s3_warehouse)
    conf.set("spark.sql.catalog.nessie.s3.endpoint", cfg.s3_endpoint)
    conf.set("spark.sql.catalog.nessie.client.region", cfg.aws_region)
    conf.set("spark.sql.catalog.nessie.s3.region", cfg.aws_region)
    conf.set("spark.sql.catalog.nessie.s3.access-key-id", cfg.aws_access_key_id)
    conf.set("spark.sql.catalog.nessie.s3.secret-access-key", cfg.aws_secret_access_key)
    conf.set("spark.sql.catalog.nessie.s3.path-style-access", "true")
    conf.set("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")

    # ── Parquet Compression & Iceberg Table Defaults (ZSTD Level 7) ───────────
    conf.set("spark.sql.parquet.compression.codec", "zstd")
    conf.set("spark.sql.catalog.nessie.table-default.write.parquet.compression-codec", "zstd")
    conf.set("spark.sql.catalog.nessie.table-default.write.parquet.compression-level", "7")

    # S3A FileSystem for standard Spark S3 access (streaming WAL checkpoints)
    conf.set("spark.hadoop.fs.s3a.endpoint", cfg.s3_endpoint)
    conf.set("spark.hadoop.fs.s3a.access.key", cfg.aws_access_key_id)
    conf.set("spark.hadoop.fs.s3a.secret.key", cfg.aws_secret_access_key)
    conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
    conf.set("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
    conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    # ── User-supplied Overrides ───────────────────────────────────────────────
    if extra_conf:
        for key, value in extra_conf.items():
            conf.set(key, value)

    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    logger.info("SparkSession created for Lakehouse | env=%s | appName=%s", env, app_name)
    return spark
