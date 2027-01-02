# Next-Phase Roadmap — Enterprise Open Data Lakehouse Platform

> **Current Baseline (Complete & Live on `main`):**
> All 5 keyless US Gov sources (`openFDA NDC`, `Shortages & Recalls`, `FAERS`, `CMS NADAC`, `NIH RxNorm`) are live end-to-end across Kafka -> Bronze -> 5 Silver tables (SCD2, DLQ, PII Vault, HIPAA NDC-11/9 conformance, 35 WAP audits) -> 4 Gold serving marts (28 WAP audits) -> Embedded DuckDB, GDPR Article 17 erasure, and Z-Order maintenance across all 18 Iceberg tables. See [README.md](README.md) and [docs/hipaa_ndc11_conformance.md](docs/hipaa_ndc11_conformance.md) for current architecture and live proofs.
>
> All upcoming work strictly adheres to the locked 5-container + embedded DuckDB stack in [DECISIONS.md](DECISIONS.md).

---

## Next 1 — Scale Benchmarking & Storage Engineering (`--scale big`)

Prove real big-data engineering performance beyond dev slices on the existing 5-source pipeline:

* **Full-Scale Ingestion & Backfill:** Run `python cli.py ingest --source all --scale big` (multi-quarter FAERS `.json.zip`, full CMS NADAC pricing history, and full ~130K openFDA NDC catalog -> `1M+` rows).
* **Storage & Query Benchmarks (`docs/benchmarks.md`):**
  * Measure raw JSON vs. Iceberg Parquet **ZSTD-7** compression ratio on SeaweedFS.
  * Benchmark DuckDB query latency and file pruning **before vs. after** `python cli.py maintain` (bin-pack + Z-Order clustering + manifest rewrites).
  * Validate multi-version SCD Type 2 price-change detection (`SPIKE_UNDER_SHORTAGE` and `PRICE_DRIFT` tiers) across multiple weekly CMS NADAC releases.
* **Event-Time Streaming Watermarks:** Tune `maxOffsetsPerTrigger`, checkpoint recovery, and late-arriving FAERS clinical report handling under sustained load.

---

## Next 2 — Observability, DLQ Replay Expansion & Analytics Layer *(0 Extra Containers)*

Make pipeline health and Gold insights effortless to inspect without adding external BI or monitoring servers:

* **Pipeline Run Telemetry (`nessie.ops._pipeline_runs`):**
  * Log per-run metrics from `run_all_silver.py`, `run_all_gold.py`, and `maintain_lakehouse.py`: rows read/written, DLQ quarantine counts, WAP audit pass/fail counts, duration, and freshness lag (`ingested_at` vs. `transformed_at`).
  * Queryable in milliseconds via `python cli.py query ops._pipeline_runs`.
* **Multi-Domain DLQ Replay (`cli.py replay-dlq`):**
  * Extend `jobs/silver/replay_dlq.py` beyond `drug_disruptions` so recovered poison pills for `faers_safety`, `nadac_pricing`, and `rxnorm_map` can also be replayed cleanly into Silver on a WAP branch.
  * Add an automated PySpark JVM test proving quarantine -> fix -> replay -> Silver convergence.
* **Curated DuckDB Analytical Playbook (`queries/` or `notebooks/`):**
  * Ready-to-run SQL reports over all 4 Gold marts: Class I recall response, top FAERS safety signals, shortage-driven price spikes, clinical substitute lookup, and Iceberg time-travel (`AS OF` Nessie snapshot/branch comparison).

---

## Next 3 — Upstream Factory Risk (`FDA Data Dashboard`) & ML Feature Table

Expand from *reactive* shortage/recall tracking to *predictive* upstream manufacturing risk:

* **Source 6: FDA Data Dashboard *(Free Email API Key)***
  * `https://api-datadashboard.fda.gov/v1/inspections_classifications` — failed factory inspections (`OAI` = Official Action Indicated).
  * `https://api-datadashboard.fda.gov/v1/compliance_actions` — FDA Warning Letters.
  * `https://api-datadashboard.fda.gov/v1/import_refusals` — border-rejected drug shipments.
* **Entity Resolution & Join Keys:** Standardize `FEI` (Facility Establishment Identifier) + normalized manufacturer names (`recalling_firm` / `labeler_name`) in Silver (`silver.fact_facility_inspections`).
* **AI-Ready Feature Table (`nessie.gold.feat_supplier_risk`):**
  * Point-in-time feature table joining `OAI` inspections, 90-day recalls/shortages, FAERS serious/death rates, and NADAC price volatility per drug/manufacturer.
  * Tag verified releases as immutable Nessie snapshots (e.g., `ml-ready-v1`) so downstream training jobs read leak-free, reproducible datasets.

---

## Next 4 — Cloud Storage Parity & Downstream AI Plug-Ins (`ai/`)

Keep core Data Engineering clean while unlocking cloud portability and applied AI:

* **Cloudflare R2 / AWS S3 Production Profile:**
  * Validate end-to-end execution against live Cloudflare R2 (`S3_ENDPOINT=https://...`) with zero code changes via `.env` parity.
  * Add scheduled batch workflow via GitHub Actions cron (zero orchestrator containers).
* **Isolated AI Boundary (`ai/` — reads Nessie-tagged `gold.feat_*` & Gold marts only):**
  1. **Shortage & Recall Risk Predictor:** Tabular ML model trained on `gold.feat_supplier_risk@ml-ready-v1` predicting 30–60 day disruption probability.
  2. **Recall & Substitute Copilot:** Lightweight tool matching unstructured `reason_for_disruption` + lot `code_info` against a hospital formulary and recommending unaffected, lowest-cost equivalents from `gold.mart_substitute_recommender`.
