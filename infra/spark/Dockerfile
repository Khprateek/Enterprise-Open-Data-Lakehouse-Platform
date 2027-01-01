FROM apache/spark:3.5.9-scala2.12-java11-python3-r-ubuntu

USER root

# Install minimal Python dependencies needed by Spark drivers
RUN pip install --no-cache-dir \
    "pyyaml>=6.0.0" \
    "python-dotenv>=1.0.0"

# Pre-bake Lakehouse JARs (Iceberg, Nessie, Kafka, S3A, AWS SDK v2) once at build time
# Eliminates slow runtime Maven resolution and .ivy2 caches inside the repository
RUN printf "from pyspark.sql import SparkSession\nSparkSession.builder.master('local[1]').getOrCreate().stop()\n" > /tmp/fetch_jars.py \
    && /opt/spark/bin/spark-submit \
    --master local[1] \
    --conf spark.jars.ivy=/tmp/.ivy2 \
    --packages \
org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.5.0,\
org.projectnessie.nessie-integrations:nessie-spark-extensions-3.5_2.12:0.77.1,\
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,\
org.apache.hadoop:hadoop-aws:3.3.4,\
com.amazonaws:aws-java-sdk-bundle:1.12.262,\
software.amazon.awssdk:bundle:2.20.18,\
software.amazon.awssdk:url-connection-client:2.20.18 \
    /tmp/fetch_jars.py \
    && cp /tmp/.ivy2/jars/*.jar /opt/spark/jars/ \
    && rm -rf /tmp/.ivy2 /tmp/fetch_jars.py

WORKDIR /opt/lakehouse
USER spark
