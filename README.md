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

**An ultra-lean 5-container Open Data Lakehouse (~860 MB idle RAM) powered by live US Federal Government pharmaceutical data (`openFDA`). See [DECISIONS.md](DECISIONS.md) for the locked minimal stack and [ROADMAP.md](ROADMAP.md) for all planned data sources.**

</div>

---

## Architecture (Locked 5 Containers + Embedded DuckDB)

```mermaid
flowchart TD
    FDA["Live US Gov openFDA APIs<br/>drug/ndc · drug/shortages · drug/enforcement"] --> KAFKA[("Apache Kafka 3.9 (KRaft)<br/>events.ndc_catalog · events.drug_disruptions")]
    KAFKA --> B["Unified Bronze Stream (1 Spark JVM · S3A WAL)<br/>bronze.raw_ndc_catalog · bronze.raw_disruptions"]
    B --> S["Silver Incremental Jobs + Nessie WAP<br/>dim_drug_products (SCD2) · fact_disruptions"]
    S --> DLQ[("quarantine.dlq_events + replay_dlq.py")]
    S <--> VAULT[("governance.pii_token_vault")]
    S --> G["Gold Disruption Command Center + WAP<br/>mart_disruption_command_center"]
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

---

## Quickstart

```bash
# 1. Install minimal dependencies (6 runtime packages)
pip install -e ".[dev]"

# 2. Start the 5 locked minimal containers
python cli.py up

# 3. Start unified Bronze S3-WAL streaming (1 terminal for all topics)
python cli.py bronze

# 4. Stream live US Gov openFDA data (keyless)
python cli.py load-ndc --limit 500 --simulate-updates 25
python cli.py poll-disruptions --limit 200 --poison-rate 0.05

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
* [ROADMAP.md](ROADMAP.md) — Complete list of planned US Gov sources (Phases 1–4) & future AI hooks.
