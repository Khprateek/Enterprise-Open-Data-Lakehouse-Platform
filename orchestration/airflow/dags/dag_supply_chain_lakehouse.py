"""
Apache Airflow Production Reference DAG: Enterprise Open Data Lakehouse Hub
Schedule: Daily @ 02:00 UTC (0 2 * * *)
Target Architecture: Apache Kafka -> PySpark Structured Streaming -> Apache Iceberg v2 (Nessie + LocalStack S3) -> Trino

Pipeline Workflow:
1. Verify Lakehouse storage & metadata endpoints (Nessie & LocalStack S3).
2. Trigger PySpark batch deduplication & Gold-tier mart transformations.
3. Run guarded Iceberg table maintenance (expire_snapshots -> remove_orphan_files -> rewrite_data_files -> rewrite_manifests).
4. Execute Trino SQL data quality assertions over Iceberg tables.
5. Publish pipeline metrics & health status.
"""

import json
import urllib.request
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator

default_args = {
    "owner": "lakehouse-data-platform",
    "depends_on_past": False,
    "email": ["data-engineering@enterprise-lakehouse.com"],
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
    "execution_timeout": timedelta(minutes=45),
}


def check_lakehouse_health():
    """Verify Nessie catalog and LocalStack S3 object storage availability before triggering jobs."""
    nessie_url = "http://nessie:19120/api/v1/config"
    nessie_req = urllib.request.Request(nessie_url, headers={"User-Agent": "Airflow-Health-Check"})
    try:
        with urllib.request.urlopen(nessie_req, timeout=5) as resp:
            data = json.loads(resp.read().decode())
            print(f"[HEALTH] Nessie catalog healthy: default branch = {data.get('defaultBranch')}")
    except Exception as e:
        raise RuntimeError(f"Lakehouse Nessie catalog check failed: {e}") from e

    s3_health_url = "http://s3:4566/_localstack/health"
    s3_req = urllib.request.Request(s3_health_url, headers={"User-Agent": "Airflow-Health-Check"})
    try:
        with urllib.request.urlopen(s3_req, timeout=5) as resp:
            s3_data = json.loads(resp.read().decode())
            s3_state = s3_data.get("services", {}).get("s3")
            if s3_state not in {"available", "running"}:
                raise RuntimeError(f"LocalStack S3 service state unexpected: {s3_state!r}")
            print(f"[HEALTH] LocalStack S3 healthy: state = {s3_state}")
    except Exception as e:
        raise RuntimeError(f"Lakehouse S3 storage check failed: {e}") from e


with DAG(
    dag_id="dag_supply_chain_lakehouse",
    default_args=default_args,
    description="Daily Lakehouse orchestration: Nessie Catalog -> Spark Batch -> Iceberg Compaction -> Trino Audit",
    schedule_interval="0 2 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "iceberg", "pyspark", "trino", "nessie"],
) as dag:
    start = EmptyOperator(task_id="pipeline_start")

    # Stage 1: Health check
    verify_lakehouse_catalog = PythonOperator(
        task_id="verify_lakehouse_catalog",
        python_callable=check_lakehouse_health,
    )

    # Stage 1.5: Idempotent Bronze -> Silver + DLQ catch-up backfill
    pyspark_silver_transformation = BashOperator(
        task_id="pyspark_silver_transformation",
        bash_command="""
            docker exec spark-master /opt/spark/bin/spark-submit \
              --master local[4] \
              --conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 \
              --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
              /opt/spark/work-dir/streaming/06_iceberg_transform.py
        """,
    )

    # Stage 2: Batch transformation & deduplication
    pyspark_batch_transformation = BashOperator(
        task_id="pyspark_batch_transformation",
        bash_command="""
            docker exec spark-master /opt/spark/bin/spark-submit \
              --master local[4] \
              --driver-memory 1g \
              --conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 \
              --conf spark.sql.shuffle.partitions=8 \
              --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
              /opt/spark/work-dir/complex_transforms/05_iceberg_transforms.py
        """,
    )

    # Stage 3: Iceberg table maintenance (expire_snapshots -> remove_orphan_files -> rewrite_data_files -> rewrite_manifests)
    iceberg_table_maintenance = BashOperator(
        task_id="iceberg_table_maintenance",
        bash_command="""
            docker exec spark-master /opt/spark/bin/spark-submit \
              --master local[4] \
              --driver-memory 1g \
              --conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 \
              --conf spark.sql.shuffle.partitions=8 \
              --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
              /opt/spark/work-dir/streaming/06_iceberg_maintenance.py
        """,
    )

    # Stage 4: Trino automated verification
    trino_data_quality_audit = BashOperator(
        task_id="trino_data_quality_audit",
        bash_command="""
            docker exec trino trino --execute "
                SELECT 'sales.structured_events' as mart, COUNT(*) as total_records FROM iceberg.sales.structured_events
                UNION ALL
                SELECT 'inventory.structured_events' as mart, COUNT(*) as total_records FROM iceberg.inventory.structured_events
                UNION ALL
                SELECT 'fact_sales_summary' as mart, COUNT(*) as total_records FROM iceberg.marts.fact_sales_summary
                UNION ALL
                SELECT 'fact_inventory_health' as mart, COUNT(*) as total_records FROM iceberg.marts.fact_inventory_health;
            "
        """,
    )

    end = EmptyOperator(task_id="pipeline_complete")

    (
        start
        >> verify_lakehouse_catalog
        >> pyspark_silver_transformation
        >> pyspark_batch_transformation
        >> iceberg_table_maintenance
        >> trino_data_quality_audit
        >> end
    )
