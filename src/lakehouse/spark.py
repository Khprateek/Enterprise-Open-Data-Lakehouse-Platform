"""Centralized SparkSession factory with Iceberg v2, Nessie WAP branch targeting, and S3FileIO."""

from __future__ import annotations

import logging
import os

from pyspark import SparkConf
from pyspark.sql import SparkSession

from .config import configure_windows_spark_env, get_config

logger = logging.getLogger(__name__)


def get_spark_session(
    env: str = "local",
    app_name: str = "PharmaSupplyChainLakehouse",
    nessie_ref: str | None = None,
    extra_conf: dict[str, str] | None = None,
) -> SparkSession:
    """Create a SparkSession configured for Iceberg v2, Project Nessie, and S3FileIO/S3A."""
    if env not in {"local", "cluster"}:
        raise ValueError(f"Unsupported SPARK_ENV={env!r}. Expected 'local' or 'cluster'.")

    cfg = get_config(env=env)
    active_ref = nessie_ref or cfg.nessie_ref
    conf = SparkConf().setAppName(app_name)

    if env == "local":
        configure_windows_spark_env()
        conf.set("spark.sql.adaptive.coalescePartitions.enabled", "true")
        if not os.getenv("SPARK_MASTER_URL") and not conf.contains("spark.master"):
            conf.setMaster("local[*]")

    if os.getenv("SPARK_MASTER_URL"):
        conf.setMaster(os.environ["SPARK_MASTER_URL"])

    conf.set("spark.sql.adaptive.enabled", "true")

    def _set_if_needed(key: str, env_var: str, default: str) -> None:
        val = os.getenv(env_var)
        if val:
            conf.set(key, val)
        elif not conf.contains(key):
            conf.set(key, default)

    _set_if_needed("spark.driver.memory", "SPARK_DRIVER_MEMORY", cfg.spark_driver_memory)
    _set_if_needed("spark.executor.memory", "SPARK_EXECUTOR_MEMORY", cfg.spark_executor_memory)
    _set_if_needed(
        "spark.sql.shuffle.partitions",
        "SPARK_SHUFFLE_PARTITIONS",
        str(cfg.spark_shuffle_partitions),
    )

    # Apache Iceberg + Project Nessie Catalog
    # Register Nessie BEFORE Iceberg so Iceberg's ExtendedParser stays outermost for Z-Order sort_order parsing
    conf.set(
        "spark.sql.extensions",
        "org.projectnessie.spark.extensions.NessieSparkSessionExtensions,"
        "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
    )
    conf.set("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
    conf.set("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
    conf.set("spark.sql.catalog.nessie.uri", cfg.nessie_uri)
    conf.set("spark.sql.catalog.nessie.ref", active_ref)
    conf.set("spark.sql.catalog.nessie.warehouse", cfg.s3_warehouse)
    conf.set("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
    conf.set("spark.sql.catalog.nessie.s3.endpoint", cfg.s3_endpoint)
    conf.set("spark.sql.catalog.nessie.client.region", cfg.aws_region)
    conf.set("spark.sql.catalog.nessie.s3.region", cfg.aws_region)
    conf.set("spark.sql.catalog.nessie.s3.access-key-id", cfg.aws_access_key_id)
    conf.set("spark.sql.catalog.nessie.s3.secret-access-key", cfg.aws_secret_access_key)
    conf.set("spark.sql.catalog.nessie.s3.path-style-access", "true")

    # ZSTD-7 Parquet Compression Defaults
    conf.set("spark.sql.parquet.compression.codec", "zstd")
    conf.set("spark.sql.catalog.nessie.table-default.write.parquet.compression-codec", "zstd")
    conf.set("spark.sql.catalog.nessie.table-default.write.parquet.compression-level", "7")

    # S3A FileSystem for Structured Streaming WAL Checkpoints & Iceberg remove_orphan_files (`s3://`)
    ssl_enabled = "true" if cfg.s3_endpoint.lower().startswith("https://") else "false"
    conf.set("spark.hadoop.fs.s3a.endpoint", cfg.s3_endpoint)
    conf.set("spark.hadoop.fs.s3a.endpoint.region", cfg.aws_region)
    conf.set("spark.hadoop.fs.s3a.access.key", cfg.aws_access_key_id)
    conf.set("spark.hadoop.fs.s3a.secret.key", cfg.aws_secret_access_key)
    conf.set("spark.hadoop.fs.s3a.path.style.access", "true")
    conf.set("spark.hadoop.fs.s3a.connection.ssl.enabled", ssl_enabled)
    conf.set("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
    conf.set("spark.hadoop.fs.s3.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")

    if extra_conf:
        for k, v in extra_conf.items():
            conf.set(k, v)

    spark = SparkSession.builder.config(conf=conf).getOrCreate()
    logger.info("SparkSession ready | env=%s | app=%s | nessie_ref=%s", env, app_name, active_ref)
    return spark
