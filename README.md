# Enterprise Open Data Lakehouse Platform
### Real-Time Pharmaceutical Supply Chain Disruption, Pricing & Safety Intelligence

<div align="center">

[![Python](https://img.shields.io/badge/Python-3.11%20%7C%203.12-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![CI](https://github.com/Khprateek/Enterprise-Open-Data-Lakehouse-Platform/actions/workflows/ci.yml/badge.svg)](https://github.com/Khprateek/Enterprise-Open-Data-Lakehouse-Platform/actions/workflows/ci.yml)
[![Kafka](https://img.shields.io/badge/Apache_Kafka-3.9_(KRaft)-231F20?logo=apache-kafka&logoColor=white)](https://kafka.apache.org/)
[![Spark](https://img.shields.io/badge/Apache_Spark-3.5-E25A1C?logo=apache-spark&logoColor=white)](https://spark.apache.org/)
[![Iceberg](https://img.shields.io/badge/Apache_Iceberg-v2_ACID-008282?logo=apache&logoColor=white)](https://iceberg.apache.org/)
[![Nessie](https://img.shields.io/badge/Project_Nessie-WAP_Catalog-336699?logo=git&logoColor=white)](https://projectnessie.org/)
[![DuckDB](https://img.shields.io/badge/DuckDB-Embedded_OLAP-FFF000?logo=duckdb&logoColor=black)](https://duckdb.org/)
[![Linter: Ruff](https://img.shields.io/badge/Linter-Ruff-orange.svg)](https://github.com/astral-sh/ruff)

**An ultra-lean 5-container Open Data Lakehouse (~860 MB idle RAM) powered by 5 live keyless US Federal Government pharmaceutical data sources (`openFDA NDC`, `Shortages & Recalls`, `FAERS`, `CMS NADAC`, `NIH RxNorm`). See [DECISIONS.md](DECISIONS.md) for the locked minimal stack and [ROADMAP.md](ROADMAP.md) for all planned phases.**

</div>

---

## Architecture (Locked 5 Containers + Embedded DuckDB)

```mermaid
flowchart TD
    GOV["5 Live Keyless US Gov Sources<br/>openFDA (NDC · Shortages · Recalls · FAERS)<br/>CMS Medicaid NADAC · NIH RxNorm"] --> KAFKA[("Apache Kafka 3.9 (KRaft)<br/>5 Topics · 16 MB/part cap")]
    KAFKA --> B["Unified Bronze Stream (1 Spark JVM · S3A WAL)<br/>5 Append-Only Iceberg Tables"]
    B --> S["Unified Silver Layer (1 Spark JVM + Nessie WAP)<br/>SCD2 · DLQ · PII Vault · HIPAA NDC-11/9 Key Conformance"]
    S --> DLQ[("quarantine.dlq_events + replay_dlq.py")]
    S <--> VAULT[("governance.pii_token_vault + GDPR Art. 17 Erasure")]
    S --> G["Unified Gold Marts (1 Spark JVM + Nessie WAP)<br/>Disruptions · Safety Signals · Price Impact · Substitutes"]
    G --> DUCK["Embedded DuckDB (0 Containers)<br/>Sub-Second Iceberg SQL over S3/R2"]
    M["Unified Maintenance (1 Spark JVM)<br/>Z-Order Sort · Compaction · Branch-Safe GC"] --> B & S & G
```

* **5 Locked Containers ([infra/docker-compose.yml](infra/docker-compose.yml), ~860 MB idle RAM):**
  1. `postgres` (~50 MB) — Nessie persistent catalog database only.
  2. `nessie` (~384 MB) — Git-like Iceberg catalog powering isolated **Write-Audit-Publish (WAP)** branches.
  3. `s3` SeaweedFS (~80 MB) — S3 / Cloudflare R2 object storage (`warehouse`, `checkpoints`, `landing`).
  4. `kafka` KRaft (~350 MB) — Real-time event bus (`16 MB/partition` cap, zero ZooKeeper).
  5. `spark` (~2 MB idle) — Unified PySpark 3.5 compute engine with pre-baked Iceberg/Nessie/Kafka/S3A JARs.
* **0-Container OLAP Engine:** Embedded **DuckDB** (`python cli.py query`) reads Iceberg tables directly off SeaweedFS/R2 via Nessie metadata with zero idle RAM.

### Visual Architecture Diagrams

#### 1. Ingestion & Bronze Layer
![Ingestion & Bronze Layer](docs/ingestion_bronze_architecture.jpg)

#### 2. Transformation & Serving Layer (Silver, Gold & Governance)
![Transformation & Serving Layer](docs/transformation_silver_gold_architecture.jpg)

---

## Transformation Layer (Silver -> Gold + Governance)

* **5 Silver Curated Tables (`python cli.py silver`):** Incremental `start-snapshot-id` reads, YAML schema contract enforcement, Dead-Letter Queue quarantine (`quarantine.dlq_events`), deterministic HMAC-SHA256 PII tokenization (`governance.pii_token_vault`) + GDPR Article 17 crypto-shredding (`python cli.py gdpr-erase`), and hash-based **SCD Type 2** for both `dim_drug_products` and `dim_drug_pricing`.
* **HIPAA NDC-11 / NDC-9 Key Conformance ([src/lakehouse/transforms/ndc.py](src/lakehouse/transforms/ndc.py)):** Pure Catalyst PySpark normalizer (zero Python UDF overhead) converting FDA 10-digit hyphenated NDCs (`4-4-2`, `5-3-2`, `5-4-1`) and 2-segment product codes (`4-4`, `5-3`, `5-4`) into CMS/HIPAA conformed `ndc_11` (`5-4-2`) and `ndc_9` (`5-4`) keys. Eliminated self-recommendations in `gold.mart_substitute_recommender` (`0003-0893-21` <-> `00003089321`) and unlocked live FDA-to-CMS `SHORTAGE_MONITOR` joins in `gold.mart_shortage_price_impact`. See full live proof in [docs/hipaa_ndc11_conformance.md](docs/hipaa_ndc11_conformance.md).
* **4 Gold Serving Marts (`python cli.py gold`):**
  1. `gold.mart_disruption_command_center` — Point-in-time SCD2 join + 90-day supplier repeat-offender risk window.
  2. `gold.mart_safety_early_warning` — FAERS adverse event severity rates, deaths, and top MedDRA reactions.
  3. `gold.mart_shortage_price_impact` — CMS NADAC wholesale price deltas correlated against active FDA shortages/recalls.
  4. `gold.mart_substitute_recommender` — NIH RxNorm clinical equivalents ranked by non-disrupted status and lowest NADAC price.

---

## Quickstart

```bash
# 1. Install minimal dependencies (6 runtime packages)
pip install -e ".[dev]"

# 2. Start the 5 locked minimal containers
python cli.py up

# 3. Start unified Bronze S3-WAL streaming (1 Spark JVM for all 5 topics)
python cli.py bronze

# 4. Stream all 5 live keyless US Gov sources -> Kafka
python cli.py ingest --source all --scale dev --poison-rate 0.05

# 5. Materialize Silver (SCD2 + DLQ + PII Vault + WAP) & Gold (WAP)
python cli.py silver
python cli.py gold

# 6. Run unified Z-Order compaction + branch-safe GC & query via DuckDB
python cli.py maintain
python cli.py query gold.mart_disruption_command_center
```

## Documentation
* [DECISIONS.md](DECISIONS.md) — Locked tech-stack contract and permanently excluded tools.
* [ARCHITECTURE.md](ARCHITECTURE.md) — Technical specification of every Data Engineering pattern.
* [docs/hipaa_ndc11_conformance.md](docs/hipaa_ndc11_conformance.md) — HIPAA NDC-11/NDC-9 key conformance rules & live cross-agency proof (FDA ↔ CMS NADAC ↔ NIH RxNorm).
* [ROADMAP.md](ROADMAP.md) — Complete list of planned US Gov sources (Phases 1–4) & future AI hooks.
