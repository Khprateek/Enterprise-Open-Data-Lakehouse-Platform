#!/usr/bin/env bash
# Run Iceberg table maintenance: guarded snapshot expiration, 3-day orphan cleanup, compaction, manifest rewrites
set -e

echo "Running Iceberg Maintenance Job in Docker..."
DOCKER_FLAGS=()
if [ -t 0 ] && [ -t 1 ]; then
    DOCKER_FLAGS+=(-it)
fi
docker exec "${DOCKER_FLAGS[@]}" spark-master /opt/spark/bin/spark-submit \
  --master "local[4]" \
  --driver-memory 1g \
  --conf spark.jars.ivy=/opt/spark/work-dir/.ivy2 \
  --conf spark.sql.shuffle.partitions=8 \
  --driver-java-options "-XX:TieredStopAtLevel=1" \
  --conf spark.executor.heartbeatInterval=60s \
  --conf spark.network.timeout=300s \
  --packages org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262,software.amazon.awssdk:bundle:2.20.18,software.amazon.awssdk:url-connection-client:2.20.18 \
  /opt/spark/work-dir/streaming/06_iceberg_maintenance.py
