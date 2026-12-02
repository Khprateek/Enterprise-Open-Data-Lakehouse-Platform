from pyspark.sql import SparkSession


def main():
    print("🚀 Starting Iceberg Maintenance Job...")

    # Setup Spark with Iceberg and Nessie packages
    spark = (
        SparkSession.builder.appName("Iceberg-Maintenance-Job")
        .config(
            "spark.jars.packages",
            "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,"
            "org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,"
            "software.amazon.awssdk:bundle:2.20.18,"
            "software.amazon.awssdk:url-connection-client:2.20.18",
        )
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions,org.projectnessie.spark.extensions.NessieSparkSessionExtensions",
        )
        .config("spark.sql.catalog.nessie", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.nessie.catalog-impl", "org.apache.iceberg.nessie.NessieCatalog")
        .config("spark.sql.catalog.nessie.uri", "http://nessie:19120/api/v1")
        .config("spark.sql.catalog.nessie.ref", "main")
        .config("spark.sql.catalog.nessie.warehouse", "s3://warehouse")
        .config("spark.sql.catalog.nessie.s3.endpoint", "http://s3:4566")
        .config("spark.sql.catalog.nessie.client.region", "us-east-1")
        .config("spark.sql.catalog.nessie.s3.region", "us-east-1")
        .config("spark.sql.catalog.nessie.s3.access-key-id", "test")
        .config("spark.sql.catalog.nessie.s3.secret-access-key", "test")
        .config("spark.sql.catalog.nessie.s3.path-style-access", "true")
        .config("spark.sql.catalog.nessie.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config("spark.hadoop.fs.s3a.endpoint", "http://s3:4566")
        .config("spark.hadoop.fs.s3a.access.key", "test")
        .config("spark.hadoop.fs.s3a.secret.key", "test")
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.sql.parquet.compression.codec", "zstd")
        .config("spark.sql.catalog.nessie.table-default.write.parquet.compression-codec", "zstd")
        .config("spark.sql.catalog.nessie.table-default.write.parquet.compression-level", "7")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")
    print("✅ Spark Session Created. Iceberg Nessie Catalog Initialized.")

    tables = [
        "nessie.inventory.raw_events",
        "nessie.sales.raw_events",
        "nessie.inventory.structured_events",
        "nessie.sales.structured_events",
        "nessie.inventory.dlq_events",
        "nessie.sales.dlq_events",
        "nessie.marts.fact_sales_summary",
        "nessie.marts.fact_inventory_health",
    ]

    failed_tables = []

    for table in tables:
        print(f"🔄 Running maintenance for {table}...")

        try:
            # 1. Compaction: Rewrite Data Files (uses table property write.parquet.compression-codec = zstd)
            print("  -> Rewriting data files (Compacting small files to ZSTD)...")
            spark.sql(f"CALL nessie.system.rewrite_data_files(table => '{table}')")

            # 2. Rewrite manifests (metadata optimization)
            print("  -> Rewriting manifest files...")
            spark.sql(f"CALL nessie.system.rewrite_manifests(table => '{table}')")

            # 3. Expire old snapshots only when table GC is enabled (Nessie disables gc.enabled by default
            #    to protect branches/time-travel; running expire_snapshots with gc.enabled=false throws ValidationException)
            gc_row = spark.sql(f"SHOW TBLPROPERTIES {table} ('gc.enabled')").first()
            gc_enabled = gc_row is not None and str(gc_row["value"]).lower() == "true"
            if gc_enabled:
                print("  -> Expiring old snapshots...")
                spark.sql(f"CALL nessie.system.expire_snapshots(table => '{table}', retain_last => 10)")
            else:
                print("  -> Skipping expire_snapshots (gc.enabled is false under Nessie catalog).")

            print(f"✅ Maintenance complete for {table}.")
        except Exception as e:
            print(f"❌ Error during maintenance for {table}: {e}")
            failed_tables.append(table)

    spark.stop()
    if failed_tables:
        raise RuntimeError(f"Maintenance failed for tables: {', '.join(failed_tables)}")

    print("🎉 All maintenance operations completed.")

if __name__ == "__main__":
    main()
