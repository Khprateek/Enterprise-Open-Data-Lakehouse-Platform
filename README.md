# Enterprise Open Data Lakehouse Platform
### Real-Time Streaming Ingestion, ACID Table Format & Distributed SQL Analytics

<div align="center">

[![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![CI](https://img.shields.io/badge/CI-Passing-brightgreen?logo=github-actions&logoColor=white)](.github/workflows/ci.yml)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-3.4-231F20?logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Iceberg](https://img.shields.io/badge/Apache_Iceberg-v2_ACID-008282?logo=apache&logoColor=white)](https://iceberg.apache.org/)
[![Nessie](https://img.shields.io/badge/Project_Nessie-Git_Catalog-336699?logo=git&logoColor=white)](https://projectnessie.org/)
[![LocalStack S3](https://img.shields.io/badge/LocalStack_/_S3-Object_Storage-FF9900?logo=amazon-s3&logoColor=white)](https://docs.localstack.cloud/user-guide/aws/s3/)
[![Trino](https://img.shields.io/badge/Trino-Distributed_SQL-DD00A1?logo=trino&logoColor=white)](https://trino.io/)
[![Code Style: Black](https://img.shields.io/badge/code%20style-black-000000.svg)](https://github.com/psf/black)
[![Linter: Ruff](https://img.shields.io/badge/Linter-Ruff-orange.svg)](https://github.com/astral-sh/ruff)

**An enterprise Open Data Lakehouse decoupling Compute, Catalog, and Storage to process high-throughput supply chain telemetry with sub-second OLAP query performance.**

</div>

---

## 📖 Executive Summary

The **Enterprise Open Data Lakehouse Platform** is a distributed, vendor-neutral data streaming and lakehouse architecture built for omnichannel supply chain operations. 

By combining **Apache Kafka**, **PySpark Structured Streaming**, **Apache Iceberg v2**, **Project Nessie**, and **Trino**, the platform achieves:
* **Zero Vendor Lock-in**: Full architectural decoupling of Storage (LocalStack S3 / S3-compatible object storage), Table Metadata (Iceberg), Catalog (Nessie), and Compute (PySpark & Trino).
* **ACID Transactions on Object Storage**: Snapshot isolation, concurrent micro-batch appends, and schema evolution directly on cloud object storage.
* **Git-like Catalog Operations**: Zero-copy branching, atomic tagging, and instant catalog rollbacks powered by Project Nessie.
* **Automated Lakehouse Maintenance**: Guarded snapshot expiration, 3-day orphan file cleanup, bin-packing file compaction (`rewrite_data_files`), and manifest tree pruning.
* **Sub-Second OLAP Serving**: Columnar partition pruning and min/max statistics evaluation unlocking interactive queries across millions of records.

---

## 🏗️ System Architecture

```mermaid
flowchart TD
    subgraph S1["1. Ingestion Layer"]
        G["Python Event Engine<br/>Multiprocessing Telemetry Generator"] -->|"Snappy/LZ4 JSON"| K1[("Kafka: sales_events<br/>16 Partitions")]
        G -->|"Snappy/LZ4 JSON"| K2[("Kafka: inventory_events<br/>16 Partitions")]
        ZK["Zookeeper"] -.->|"Cluster Coordination"| K1
        ZK -.->|"Cluster Coordination"| K2
    end

    subgraph S2["2. Stream Processing Layer"]
        SPARK["PySpark Structured Streaming<br/>Spark 3.5 · 5s Micro-Batch · S3 WAL Checkpoint"]
        K1 --> SPARK
        K2 --> SPARK
    end

    subgraph S3["3. Lakehouse Storage & Catalog Tier"]
        SPARK -->|"S3FileIO / Parquet"| S3_RAW[("LocalStack S3 / Object Storage<br/>iceberg.sales / iceberg.inventory")]
        NESSIE["Project Nessie Catalog<br/>Git-like Commit Log · Branch: main"] -.->|"Metadata & Atomic Commits"| S3_RAW
    end

    subgraph S4["4. Batch Enrichment & Table Maintenance"]
        SPARK_TRANS["PySpark Transformation Engine<br/>Windowed Deduplication · MERGE INTO"] -->|"Gold Marts"| S3_GOLD[("marts.fact_sales_summary")]
        SPARK_MAINT["Table Maintenance Worker<br/>Expire Snapshots · Orphan Cleanup · Compaction · Manifest Rewrites"] -->|"Optimizes Files"| S3_RAW
        SPARK_MAINT -->|"Optimizes Files"| S3_GOLD
    end

    subgraph S5["5. Analytical Serving Layer"]
        TRINO["Trino Distributed SQL Engine<br/>Metadata Zero-Copy Optimization"] -->|"Sub-Second OLAP"| S3_GOLD
        TRINO -->|"Ad-Hoc Audits"| S3_RAW
    end
```

---

## 🚀 Key Highlights & Engineering Achievements

* **High-Throughput Streaming Ingestion**: Multi-worker telemetry producer streaming sales and inventory transactions across 16 Kafka partitions with zero packet drop.
* **Fault-Tolerant Micro-Batch Processing**: PySpark Structured Streaming with dynamic backpressure (`maxOffsetsPerTrigger=50,000`) and S3-persisted write-ahead logs providing end-to-end idempotent processing.
* **Enterprise Open Lakehouse Storage**: Iceberg v2 ACID tables utilizing native `S3FileIO` and ZSTD-compressed Parquet storage on LocalStack S3 / S3-compatible object storage, completely eliminating cloud object listing overhead.
* **Versioned Catalog with Project Nessie**: Transactional Git-like catalog branching (`main`), enabling snapshot isolation, zero-copy rollbacks, and concurrent atomic commits.
* **Distributed Batch & Deduplication**: Windowed event deduplication (`ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY timestamp DESC)`) and partition-pruned `MERGE INTO` operations eradicating driver OOMs and executor shuffle spills.
* **Automated Table Maintenance**: Guarded Nessie-safe snapshot expiration (24h retention + minimum 10 snapshots), 3-day orphan file removal (`remove_orphan_files`), 128 MB bin-packing compaction (`rewrite_data_files`) reducing small-file fragmentation by over 80%, and manifest rewrites (`rewrite_manifests`).

---

## 📂 Repository Structure

```text
├── .github/                            # GitHub Actions CI pipeline
│   └── workflows/ci.yml                # Automated test, lint & syntax CI pipeline
├── assets/                             # Visual media, Power BI templates & executive reports
│   ├── Executive_Control_Tower.pbit    # Power BI template model
│   └── Executive_Control_Tower.pdf     # Executive report export
├── conf/                               # Cluster and connector configuration templates
│   └── spark/                          # Spark winutils setup destination
├── docker/                             # Docker bootstrap & service configs
│   ├── s3-init/                        # LocalStack S3 bucket initialization
│   └── trino/                          # Trino Iceberg connector catalog configuration
├── powerbi/                            # DAX measures and model schemas
│   ├── measures/                       # Modular DAX measure definitions
│   └── model_definitions/              # Semantic model schema specification
├── pyspark_jobs/                       # PySpark Lakehouse compute jobs
│   ├── complex_transforms/             # Batch aggregation and dimensional modeling
│   │   └── 05_iceberg_transforms.py    # Batch Gold mart builder
│   ├── streaming/                      # Real-time structured streaming jobs
│   │   ├── 04_iceberg_stream.py        # Kafka to Iceberg v2 ingestion stream
│   │   ├── 06_iceberg_transform.py     # Incremental Bronze -> Silver & DLQ backfill (availableNow)
│   │   └── 06_iceberg_maintenance.py   # Guarded GC, orphan cleanup, compaction & manifest rewrites
│   ├── utils/                          # Shared Lakehouse utilities
│   │   ├── spark_session.py            # Centralized SparkSession factory (Iceberg + Nessie)
│   │   ├── pyspark_env_config.py       # Lakehouse environment configuration
│   │   └── logging_utils.py            # Structured logging setup
│   └── verify_setup.py                 # Pre-flight environment verification script
├── scripts/                            # Operational runners & automation scripts
│   ├── README.md                       # Complete scripts usage guide
│   ├── kafka_data_generator.py         # Multi-worker streaming event engine
│   ├── run_iceberg_stream.cmd / .sh    # Spark streaming submit runner
│   ├── run_iceberg_transform.cmd / .sh # Spark continuous transform submit runner
│   ├── run_iceberg_batch_transform.cmd / .sh # Spark batch transform submit runner
│   ├── run_iceberg_maintenance.cmd / .sh     # Table compaction & maintenance runner
│   ├── start_environment.cmd / .sh     # One-click environment bootstrap
│   └── setup_winutils.py               # Windows Hadoop winutils setup tool
├── sql/                                # Analytics & Lakehouse queries
│   └── trino_lakehouse_queries.sql     # Trino analytical, metadata, and time-travel SQL
├── tests/                              # Automated verification & limit testing suite
│   ├── benchmark_suite.py              # Performance, Stress, Capacity, Scalability & Resilience tests
│   ├── validate_dataset.py             # Lakehouse schema contract & data quality validation suite
│   └── README.md                       # Test catalog & execution instructions
├── .editorconfig                       # Consistent multi-editor formatting rules
├── .env.example                        # Environment variables template
├── .gitattributes                      # Git line ending normalization & binary handling
├── .gitignore                          # Comprehensive production ignore patterns
├── ARCHITECTURE.md                     # Comprehensive technical architecture
├── docker-compose.yml                  # Complete Lakehouse Docker topology
├── Makefile                            # Standard command-line automation targets
├── pyproject.toml                      # Modern Python packaging & tool configurations
├── README.md                           # Master project documentation
├── requirements.txt                    # Python project dependencies
└── start_environment.cmd               # Root convenience bootstrap shortcut
```

---

## ⚡ Quickstart: How to Run the Platform

### 1. Prerequisites
* **Operating System**: Windows 10/11, macOS, or Linux.
* **Docker Desktop**: Running with Compose v2.
* **Python**: 3.10+ (Python 3.12 recommended).
* **Java**: OpenJDK 11, 17, or 21 (LTS).

### 2. Environment Setup
Clone the repository and install the dependencies:

```bash
# Clone repository
git clone https://github.com/Khprateek/Enterprise-Open-Data-Lakehouse-Platform.git
cd Enterprise-Open-Data-Lakehouse-Platform

# Create and activate virtual environment
python -m venv .venv

# On Windows (PowerShell):
.\.venv\Scripts\Activate.ps1
# On Linux / macOS:
source .venv/bin/activate

# Install Lakehouse dependencies
pip install -r requirements.txt
```

Verify your local configuration:
```bash
python pyspark_jobs/verify_setup.py
```

### 3. Bootstrap Lakehouse Services (Docker)
Start Kafka, Zookeeper, Spark Master, LocalStack S3, Nessie, and Trino:

```bash
# Via Make (Universal)
make up

# Or via Docker Compose directly
docker compose up -d
```
*Verify containers are running via `docker ps`.*

### Persistent Docker Data

Compose stores LocalStack S3 state (`gresau/localstack-persist:3.5` with `PERSIST_S3=1`),
Nessie's PostgreSQL catalog (`JDBC2`), and Kafka/ZooKeeper data in named Docker volumes
(keeping POSIX filesystem permissions intact on Windows). The S3 init hook creates the
`warehouse` and `checkpoints` buckets idempotently when missing, and Spark streaming
checkpoints are written directly to `s3a://checkpoints` alongside `s3://warehouse`.

To prevent runaway disk usage, Kafka retention is bounded (`KAFKA_LOG_RETENTION_HOURS=2`,
`KAFKA_LOG_RETENTION_BYTES=268435456`) and container logs are rotated (`10m` × `3` files).
On Windows, point **Docker Desktop → Settings → Resources → Advanced → Disk image location**
to your `D:` drive so named Docker volumes do not fill `C:`.

`docker compose down` preserves all named volumes (`warehouse`, `checkpoints`, Nessie catalog,
and Kafka offsets stay in sync). `docker compose down -v` (or `make down-v`) removes all named
volumes and resets the platform cleanly from scratch.

### 4. Run the Streaming & Transformation Pipelines
Start the telemetry generator, streaming ingestion, and batch/maintenance jobs via `make` or the scripts in `scripts/`:

```bash
# 1. Start producing Kafka telemetry
make generator

# 2. Launch PySpark Structured Streaming (Kafka -> Iceberg)
make stream

# 3. Run deduplication & Gold mart materialization
make silver-transform
make transform

# 4. Run Iceberg bin-pack compaction & snapshot expiration
make maintenance
```

*(On Windows without `make`, use `.\scripts\start_environment.cmd`, `.\scripts\run_iceberg_stream.cmd`, `.\scripts\run_iceberg_transform.cmd`, `.\scripts\run_iceberg_batch_transform.cmd`, and `.\scripts\run_iceberg_maintenance.cmd`.)*

---

## 📊 Querying the Lakehouse with Trino

You can run distributed SQL queries over the Iceberg tables directly using Trino:

```powershell
# Open Trino CLI inside container
docker exec -it trino trino --catalog iceberg --schema marts
```

### Sample Analytical Queries:
```sql
-- Query Gold-tier aggregated sales summary
SELECT 
    event_date,
    product_id,
    total_revenue,
    total_units_sold,
    transaction_count
FROM iceberg.marts.fact_sales_summary
ORDER BY total_revenue DESC
LIMIT 10;

-- Inspect Git-like commit snapshots recorded by Nessie
SELECT 
    committed_at,
    snapshot_id,
    operation,
    summary['total-records'] as total_records
FROM iceberg.sales."raw_events$snapshots"
ORDER BY committed_at DESC;
```

---

## 🔬 Empirical Benchmarks, Limit Testing & Metric Verification

Every throughput, storage compression, capacity, and query latency metric cited in this project is backed by an automated **5-Stage Engineering Benchmark Suite**:

* 🧪 **[Automated Benchmark Harness (`tests/benchmark_suite.py`)](tests/benchmark_suite.py)** — Executable CLI test suite that queries real Kafka broker watermarks, Spark Streaming telemetry, and Iceberg metadata tables via Trino.

| Engineering Metric | Formal Test Classification | Empirical Verification Method |
| :--- | :--- | :--- |
| **~30,000 events/sec** & **0% Packet Loss** | **Performance & Throughput Testing** | Measures Kafka broker partition high-watermark offset deltas ($\Delta \text{Offsets}$) across 32 total partitions over a sustained 10s–60s burst using `librdkafka` C-batching (`linger.ms=5`, `lz4`, `100K` buffer pool). |
| **maxOffsets=50K**, **5s Trigger** & **WAL Recovery** | **Stress & Backpressure Testing** | Floods Kafka at 30K ev/s while verifying Spark Structured Streaming throttles micro-batches to `50,000` offsets/trigger without JVM OOMs and recovers cleanly from S3 WAL checkpoints. |
| **65% Storage Reduction** & **Zero-Copy Rollback** | **Resilience & Storage Efficiency Testing** | Queries `iceberg.sales."raw_events$files"` to compare raw JSON byte footprint (~168 B/row) against Dictionary + RLE encoded columnar Parquet (~52 B/row) and verifies Nessie snapshot isolation (`raw_events$snapshots`). |
| **430M+ Event Capacity** & **0 Disk Spills** | **Capacity & Volume Scaling Testing** | Evaluates 4-hour peak burst capacity ($30\text{K ev/s} \times 14,400\text{s} = 432\text{M}$ events) and 24-hour steady capacity ($5\text{K ev/s} \times 86,400\text{s} = 432\text{M}$ events) while verifying windowed `ROW_NUMBER()` deduplication & `MERGE INTO` upsert throughput. |
| **80%+ File Compaction** & **Sub-Second Trino OLAP** | **Scalability & Compaction Testing** | Compares uncompacted streaming micro-batch file accumulation against `CALL nessie.system.rewrite_data_files(...)` bin-packing (reducing 48 files/min to 1–4 files) and benchmarks Trino OLAP query latency ($< 1.0\text{s}$). |

```powershell
# Run the complete verification suite and export JSON telemetry report
python tests/benchmark_suite.py --test all
```

---

## 🛑 How to Stop the Environment

When you are finished testing, reclaim system resources:

1. **Stop containers preserving data**:
   ```powershell
   docker-compose stop
   ```
2. **Tear down containers**:
   ```powershell
   docker-compose down
   ```
3. **Full reset (wipes all volumes & tables)**:
   ```powershell
   docker-compose down -v
   ```

