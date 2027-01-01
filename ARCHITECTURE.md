# Enterprise Open Data Lakehouse Platform
## Technical Architecture Specification (v2.1 — Locked 5-Container Minimal Stack)

> See [DECISIONS.md](DECISIONS.md) for the locked technology constraints and [ROADMAP.md](ROADMAP.md) for all planned data sources.

---

## 1. Locked Minimal Infrastructure (~860 MB Idle RAM)

| Component | Idle RAM | Single Responsibility |
| :--- | :---: | :--- |
| **`postgres`** (`postgres:16-alpine`) | ~50 MB | Persistent JDBC version store required by Project Nessie. |
| **`nessie`** (`projectnessie/nessie:0.77.1`) | ~384 MB | Git-like Iceberg catalog enabling isolated **Write-Audit-Publish (WAP)** branches, atomic merges, and immutable snapshot tags. |
| **`s3`** (`chrislusf/seaweedfs`) | ~80 MB | S3-compatible object storage (`warehouse`, `checkpoints`, `landing`) with env-driven Cloudflare R2 / AWS S3 parity. |
| **`kafka`** (`apache/kafka:3.9.1` KRaft) | ~350 MB | Real-time streaming event bus with bounded `16 MB/partition` disk cap. |
| **`spark`** (pre-baked `apache/spark:3.5.9`) | ~2 MB | Single unified PySpark engine for Bronze streaming, Silver/Gold batch transforms, and Iceberg maintenance. |
| **DuckDB** *(embedded Python — 0 containers)* | **0 MB** | Zero-RAM sub-second SQL queries directly over Iceberg on S3/R2 via `src/lakehouse/query/duckdb_client.py`. |

---

## 2. Core Data Engineering Patterns

- **Strict Medallion Isolation:**
  - **Bronze** (`jobs/bronze/stream_to_bronze.py`): One Spark JVM streams all Kafka topics into append-only Iceberg tables (`bronze.raw_ndc_catalog`, `bronze.raw_disruptions`) with S3A WAL checkpoints and `maxOffsetsPerTrigger=50000`.
  - **Silver** (`jobs/silver/`): Owns YAML contract enforcement, additive Iceberg schema evolution, DLQ quarantine + replay, native JVM PII tokenization into `governance.pii_token_vault`, incremental Iceberg `start-snapshot-id` reads, deduplication, and hash-based **SCD Type 2** (`dim_drug_products`).
  - **Gold** (`jobs/gold/build_disruption_marts.py`): Point-in-time SCD Type 2 join + 90-day supplier repeat-offender window powering `gold.mart_disruption_command_center`.
- **Zero-Bad-Data Write-Audit-Publish (WAP):** Every Silver and Gold run writes to an isolated Nessie branch (`wap_<job>_<ts>`), runs declarative YAML checks (`contracts/expectations/`), and atomically merges into `main` only when 100% pass.
- **Unified Maintenance (`jobs/maintenance/maintain_lakehouse.py`):** Runs in one Spark JVM — enforces Nessie single-branch safety (`main` only), expires snapshots (24h, retain >= 10), removes orphan files (>= 72h floor), bin-packs Bronze/DLQ/Vault, **Z-Orders** Silver & Gold (`product_ndc`, `labeler_name`/`recalling_firm`/`manufacturer_name`), and rewrites manifest trees.
- **AI-Ready Boundary:** Immutable Nessie-tagged `gold.feat_*` Iceberg tables allow future ML/LLM workloads under `ai/` to read leak-free point-in-time features directly with zero changes to core DE pipelines.
