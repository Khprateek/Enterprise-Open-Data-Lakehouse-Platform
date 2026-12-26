# Enterprise Open Data Lakehouse Platform
## Comprehensive Architecture Specification

This document provides an in-depth technical specification of the **Enterprise Open Data Lakehouse Platform**. The system is built entirely on open-source, vendor-neutral technologies—decoupling compute, catalog, and storage to process high-throughput streaming supply chain telemetry and serve sub-second analytical queries.

---

## 🏗️ 1. High-Level System Architecture

```mermaid
flowchart TD
    subgraph S1["1. Event Generation & Streaming Ingestion"]
        G["Python Telemetry Generator<br/>(Multiprocessing Event Engine)"] -->|"JSON Telemetry"| K1[("Redpanda: sales_events<br/>16 Partitions")]
        G -->|"JSON Telemetry"| K2[("Redpanda: inventory_events<br/>16 Partitions")]
        RP_CONSOLE["Redpanda Console & Schema Registry<br/>Port 8082 · Port 18081"] -.->|"Cluster & Schema Ops"| K1
    end

    subgraph S2["2. Distributed Stream Processing"]
        SPARK_STREAM["PySpark Structured Streaming<br/>5s Micro-Batch · S3 WAL Checkpoints"]
        K1 --> SPARK_STREAM
        K2 --> SPARK_STREAM
    end

    subgraph S3["3. Open Lakehouse Storage & Catalog Tier"]
        SPARK_STREAM -->|"S3FileIO / Parquet"| ICE_RAW[("SeaweedFS S3 / Cloudflare R2 Parity<br/>iceberg.sales / iceberg.inventory")]
        NESSIE["Project Nessie Catalog<br/>Git-like Transactional Branching<br/>Branch: main"] -.->|"Metadata & Snapshot Commits"| ICE_RAW
    end

    subgraph S4["4. Continuous Transformation & Table Maintenance"]
        SPARK_TRANS["PySpark Transformations<br/>Deduplication · MERGE INTO"] -->|"Calculates"| ICE_GOLD[("Iceberg Gold Marts<br/>marts.fact_sales_summary")]
        SPARK_MAINT["Iceberg Table Maintenance<br/>Expire Snapshots · Orphan Cleanup · Compaction · Manifest Rewrites"] -->|"Optimizes"| ICE_RAW
        SPARK_MAINT -->|"Optimizes"| ICE_GOLD
    end

    subgraph S5["5. Analytical Serving Layer"]
        TRINO["Trino Distributed SQL Engine<br/>Metadata Zero-Copy Optimization"] -->|"Federated Queries"| ICE_GOLD
        TRINO -->|"Ad-Hoc Inspection"| ICE_RAW
    end
```

---

## 📡 2. Ingestion Layer: Event Engine & Redpanda (Kafka API)

The ingestion layer simulates a global omnichannel retail and supply chain network, emitting concurrent sales orders and warehouse inventory stock changes.

### Topic Configurations (`sales_events` & `inventory_events`)
* **`sales_events`** (16 Partitions):
  * **Payload Schema**: `event_id` (UUID), `timestamp` (Unix epoch), `product_id` (SKU), `customer_id` (String), `revenue` (Float), `units_sold` (Integer).
  * **Ingestion Characteristics**: High burst capability, sub-millisecond producer latency, LZ4 compression.
* **`inventory_events`** (16 Partitions):
  * **Payload Schema**: `event_id` (UUID), `timestamp` (Unix epoch), `product_id` (SKU), `warehouse_id` (Facility Code), `quantity_change` (Signed Integer), `event_type` (`RECEIPT`, `PICK`, `ADJUSTMENT`).
  * **Ingestion Characteristics**: Partitioned to preserve inventory order per facility and SKU.

---

## ⚡ 3. Real-Time Stream Processing: PySpark Structured Streaming

The stream processing engine (`04_iceberg_stream.py`) runs PySpark 3.5 on Scala 2.12 within containerized Spark clusters.

### Core Streaming Guarantees:
1. **Dynamic Backpressure**: Configured with `maxOffsetsPerTrigger=50000` (configurable via `MAX_OFFSETS_PER_TRIGGER`) to prevent memory thrashing and executor OOMs during traffic spikes.
2. **Exactly-Once Semantics (EOS)**: Achieved via S3 write-ahead log (WAL) checkpointing combined with Apache Iceberg's transactional atomic table commits.
3. **Trigger Interval**: Configured at a 5-second micro-batch trigger cadence, balancing latency against Parquet file size creation.

---

## 🧊 4. Storage & Catalog Tier: Apache Iceberg v2 & Project Nessie

The lakehouse tier replaces proprietary cloud data warehouses with an open, portable storage architecture.

### Decoupled Components:
* **Table Format**: **Apache Iceberg v2** format with native row-level deletion support, hidden partitioning, and schema evolution.
* **Metadata & Catalog**: **Project Nessie** acts as a transactional Git-like catalog. Every streaming commit is recorded as an atomic snapshot on the `main` branch, enabling zero-copy branch creation, tag isolation, and instant rollbacks.
* **Storage Protocol**: Direct **S3FileIO** (`org.apache.iceberg.aws.s3.S3FileIO`) over SeaweedFS S3 locally (`weed mini`, Apache 2.0) with env-driven Cloudflare R2 parity (`AWS_REGION=auto`, TLS enabled automatically when `S3_ENDPOINT` uses `https://`), bypassing S3A Hadoop listing bottlenecks and achieving cloud-native multi-part upload throughput.
* **Compression**: ZSTD-compressed columnar Parquet files (compression level 7) with built-in column min/max statistics for partition and data file pruning.

---

## 🔄 5. Processing & Serving Tier: Deduplication & Gold Marts

### Transformation Workflow (`06_iceberg_transform.py` / `05_iceberg_transforms.py`)
1. **Incremental Bronze → Silver Backfill (`06_iceberg_transform.py`)**: Uses `availableNow=True` micro-batches with unified validation rules (`schemas.py` / `normalization.py`) to deduplicate valid events and quarantine poison records into partitioned `dlq_events` tables.
2. **Windowed Deduplication & Gold Marts (`05_iceberg_transforms.py`)**: Resolves duplicate streaming telemetry via window functions:
   ```sql
   ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY timestamp DESC)
   ```
   and merges deduplicated aggregates into Gold-tier tables (`nessie.marts.fact_sales_summary`, `nessie.marts.fact_inventory_health`) partitioned by date using watermark lookback tracking (`_pipeline_watermarks`).
3. **Serving Engine**: **Trino 440+** directly queries Iceberg metadata without interacting with Spark, serving sub-second interactive BI queries and analytics dashboards.

---

## 🧹 6. Lakehouse Table Maintenance & Compaction

Streaming ingestion frequently results in small-file fragmentation ("small-files problem"). To guarantee sustained analytical query performance without breaking Nessie branch safety, the maintenance worker (`06_iceberg_maintenance.py`) first verifies that only the `main` reference is active in Nessie (blocking table-level GC if extra branches or tags exist) and then runs procedures in safe order:

1. **Snapshot Expiration (`expire_snapshots`)**: Expires snapshots older than 24 hours (`SNAPSHOT_RETENTION_HOURS=24`) while preserving at least 10 recent snapshots (`SNAPSHOT_RETAIN_LAST=10`), protecting long-running Trino queries and time-travel.
2. **Orphan File Cleanup (`remove_orphan_files`)**: Reclaims unreferenced physical files from S3 using a 3-day safety buffer (`ORPHAN_RETENTION_HOURS=72`).
3. **Bin-Packing Compaction (`rewrite_data_files`)**: Merges fragmented Parquet files into optimal 128 MB blocks (`target-file-size-bytes=134217728`).
4. **Manifest Rewriting (`rewrite_manifests`)**: Optimizes Iceberg manifest trees to reduce metadata listing overhead during Trino query planning.
