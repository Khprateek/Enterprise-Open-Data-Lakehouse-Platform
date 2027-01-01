# Architecture Decision Record & Locked Tech Stack (`DECISIONS.md`)

> **Status: LOCKED.**
> This file is the binding architectural contract for the **Enterprise Open Data Lakehouse Platform**.
> Any new feature or phase (Phases 1–4) MUST use **only** the approved stack below. Do not introduce alternative engines, sidecar daemons, or infrastructure-as-code frameworks.

---

## 1. The Locked Minimal Stack (5 Containers + Embedded DuckDB)

| Layer | Locked Choice | Why This Alone Is Enough |
| :--- | :--- | :--- |
| **Object Storage** | **SeaweedFS S3** (local) / **Cloudflare R2 or AWS S3** (prod) | Apache 2.0, ~80 MB RAM, env-driven S3 parity. |
| **Table Format** | **Apache Iceberg v2** (Parquet ZSTD-7) | ACID transactions, hidden partitioning, Z-Ordering, schema evolution, time travel. |
| **Catalog & WAP** | **Project Nessie** + **`postgres:16-alpine`** (Nessie metadata DB only) | Git-like Write-Audit-Publish branching, atomic merges, and immutable snapshot tags. Postgres exists **strictly** so Nessie metadata persists across restarts (~50 MB RAM). |
| **Event Bus** | **Apache Kafka 3.9 (KRaft)** | Industry-standard streaming ingestion, partitioning, idempotency, bounded `16 MB/partition` retention. |
| **Compute Engine** | **Apache Spark 3.5 (PySpark) ONLY** | Single unified engine for Streaming (Bronze), Batch Transformations (Silver SCD2/DLQ/Tokenization, Gold Marts), and Iceberg Maintenance (Z-Order + GC). |
| **SQL Serving / OLAP** | **Embedded DuckDB** (`0` containers, `0` idle RAM) | Sub-second SQL directly over Iceberg on S3/R2 via Nessie metadata without a heavy query-engine cluster. |
| **Contracts & Quality** | **Git-versioned YAML (`contracts/`) + Native PySpark** | Schema enforcement, additive Iceberg schema evolution, DLQ routing, and WAP assertions with zero external services. |
| **Runner / CLI** | **Single Python `cli.py`** | One cross-platform entrypoint replacing `.cmd`, `.sh`, `Makefile`, and orchestrator containers. |

---

## 2. Permanently Excluded Technologies (DO NOT ADD)

The following tools and alternatives are **permanently banned** from this repository to prevent stack sprawl and resource bloat:

1. **No External Query Clusters:**
   - **Never add** Trino, Presto, Starburst, ClickHouse, Doris, or StarRocks. *(Embedded DuckDB + Spark SQL cover all serving and analytical queries.)*
2. **No CDC Connectors / ELT Sidecars:**
   - **Never add** Debezium, Kafka Connect, Airbyte, Fivetran, Meltano, or dlt. *(All planned Phase 1–4 sources are public US Government HTTP/REST APIs and bulk downloads; Python bridges stream directly into Kafka, and PySpark detects changes via SHA-256 `record_hash` → SCD Type 2.)*
3. **No Alternative Streaming Brokers or Legacy Coordinators:**
   - **Never add** Redpanda, Apache Pulsar, RabbitMQ, NATS, or ZooKeeper. *(Kafka KRaft is locked.)*
4. **No Extra Transformation or Streaming Engines:**
   - **Never add** dbt, Apache Flink, Apache Beam, or secondary dataframe engines in pipeline jobs. *(PySpark is the single compute engine across Bronze, Silver, Gold, and Maintenance.)*
5. **No Orchestrator Servers:**
   - **Never add** Apache Airflow, Dagster, Prefect, Kestra, or Mage containers. *(Run via `cli.py` locally or simple cron / GitHub Actions.)*
6. **No DevOps / IaC Bloat (Pure Data Engineering Focus):**
   - **Never add** Terraform, Pulumi, Ansible, Kubernetes manifests, or Helm charts. *(One single `infra/docker-compose.yml` only.)*
7. **No Heavy Governance Sidecars:**
   - **Never add** Confluent Schema Registry, Great Expectations, Soda, Apache Ranger, or HashiCorp Vault containers. *(Native YAML contracts, PySpark WAP auditor, and `nessie.governance.pii_token_vault` cover all governance needs.)*
8. **No Premature AI / MLOps Infrastructure:**
   - **Never add** MLflow, Feast, Ray, or Vector Databases into the core Data Engineering stack. *(Future AI modules plug in later under a separate `ai/` boundary reading immutable Nessie-tagged `gold.feat_*` Iceberg tables.)*

---

## 3. Core Engineering Simplification Rules

- **One Spark session per stage:** Combine sibling Bronze streams into `jobs/bronze/stream_to_bronze.py` and combine Z-Order optimization + branch-safe GC into `jobs/maintenance/maintain_lakehouse.py` instead of booting separate JVMs per table.
- **No dead flags or half-removed integrations:** If a component is cut, remove **100%** of its config, Docker services, CLI flags, env vars, dependencies, and docs.
- **Minimum Python dependencies:** Only install packages actively imported by runtime code (`confluent-kafka`, `pyspark`, `duckdb`, `requests`, `pyyaml`, `python-dotenv`).
