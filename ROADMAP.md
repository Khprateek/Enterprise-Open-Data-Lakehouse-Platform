# Data Sources & Phased Expansion Roadmap

Complete master list of all free, official US Government data sources planned for the **Enterprise Open Data Lakehouse Platform (Pharmaceutical Supply Chain Intelligence)**. Every source joins cleanly on official standardized keys (`NDC`, `RxCUI`, `UNII`, `FEI`, `Company Name`).

---

## Phase 1 — Core Foundation *(Implemented — Keyless)*
* **Source 1A: openFDA National Drug Code (NDC) Directory**
  * **Endpoint:** `https://api.fda.gov/drug/ndc.json` (also ~27 MB bulk zip via `https://api.fda.gov/download.json`)
  * **Format / Scale:** JSON · ~130,000 active & discontinued drug SKUs
  * **Join Key:** `product_ndc`, `packaging_ndcs`
  * **Target Table:** `nessie.silver.dim_drug_products` (**SCD Type 2** catalog history)
  * **Ingestion Script:** `sources/fda_ndc_loader.py` (streams directly to Kafka `events.ndc_catalog`; PySpark computes SHA-256 `record_hash` diffs for SCD Type 2)
* **Source 1B: openFDA Drug Shortages**
  * **Endpoint:** `https://api.fda.gov/drug/shortages.json`
  * **Format / Scale:** Live JSON API · continuously updated active & resolved shortages
  * **Join Key:** `product_ndc`, `generic_name`, `company_name`
  * **Target Table:** `nessie.silver.fact_disruptions` (`source_type = 'SHORTAGE'`)
  * **Ingestion Script:** `sources/fda_disruptions_poller.py`
* **Source 1C: openFDA Drug Recall Enforcement Reports**
  * **Endpoint:** `https://api.fda.gov/drug/enforcement.json`
  * **Format / Scale:** Live JSON API · Class I / II / III drug recalls + lot codes (`code_info`)
  * **Join Key:** `product_ndc`, `recalling_firm`, `recall_number`
  * **Target Table:** `nessie.silver.fact_disruptions` (`source_type = 'RECALL'`) → `nessie.gold.mart_disruption_command_center`
  * **Ingestion Script:** `sources/fda_disruptions_poller.py`

---

## Phase 2 — Big-Data Scale, Privacy & Early Safety Signals *(Next — Keyless)*
* **Source 2: openFDA FAERS Drug Adverse Events**
  * **Endpoint:** `https://api.fda.gov/download.json` → `results.drug.event` (~1,800 quarterly `.json.zip` files) or live `https://api.fda.gov/drug/event.json`
  * **Format / Scale:** Nested JSON · **2M–5M rows/year** (up to **100 GB+ / 18M+ rows** full history)
  * **Join Key:** `product_ndc`, `unii`, `brand_name`, `receive_date`
  * **Target Tables:** `nessie.bronze.raw_faers` → `nessie.silver.fact_safety_events` → `nessie.gold.mart_safety_early_warning`
  * **DE Concepts Unlocked:**
    * Event-time watermarking (`withWatermark("receive_date", "7 days")`) for late clinical reports
    * Additive schema evolution across historical FAERS quarters
    * Patient/reporter PII tokenization + isolated vault + **1-command GDPR Article 17 Right-to-Erasure** (`jobs/maintenance/run_gdpr_erasure.py`)
    * Multi-million-row ZSTD-7 compression & Z-Order compaction benchmarks

---

## Phase 3 — Wholesale Drug Pricing & Margin Drift *(Planned — Keyless)*
* **Source 3: CMS Medicaid NADAC (National Average Drug Acquisition Cost)**
  * **Portal / Endpoint:** `https://data.medicaid.gov` (search *"NADAC (National Average Drug Acquisition Cost)"* — CSV/JSON API per year)
  * **Format / Scale:** Weekly CSV/JSON · **1.5M+ rows/year**
  * **Join Key:** Exact 11-digit `NDC` + `effective_date`
  * **Target Tables:** `nessie.silver.dim_drug_pricing` (**SCD Type 2** price history) → `nessie.gold.mart_shortage_price_impact`
  * **Business Outcome:** Quantifies exact `%` wholesale price spikes caused by active FDA shortages & tracks manufacturer price creep.

---

## Phase 4 — Clinical Substitutes, Factory Inspections & AI Features *(Planned)*
* **Source 4A: NIH / NLM RxNorm Clinical Drug Graph *(Keyless)***
  * **Endpoints:** `https://rxnav.nlm.nih.gov/REST/ndcstatus.json?ndc=...`, `https://rxnav.nlm.nih.gov/REST/relatedndc`, `https://rxnav.nlm.nih.gov/REST/rxcui/{rxcui}/related.json`
  * **Join Key:** `NDC` ↔ `RxCUI`
  * **Target Table:** `nessie.gold.mart_substitute_recommender`
  * **Business Outcome:** Automatically ranks **unaffected, non-recalled clinical equivalent NDCs** by lowest CMS NADAC unit price.
* **Source 4B: FDA Data Dashboard — Plant Inspections & Import Refusals *(Free Email Key)***
  * **Endpoints:**
    * `https://api-datadashboard.fda.gov/v1/inspections_classifications` (`OAI` = Official Action Indicated failed inspection)
    * `https://api-datadashboard.fda.gov/v1/compliance_actions` (Warning Letters)
    * `https://api-datadashboard.fda.gov/v1/import_refusals`
  * **Join Key:** `FEI` (Facility Establishment Identifier) & firm name
  * **Target Table:** `nessie.gold.feat_supplier_risk` (**AI-Ready Point-in-Time Feature Table** tagged as immutable Nessie snapshot `ml-ready-v1`)
  * **Future AI Plug-Ins (`ai/`):**
    1. **ML Shortage/Recall Risk Predictor** trained on `gold.feat_supplier_risk` (OAI inspections + FAERS spikes + NADAC price jumps).
    2. **LLM/RAG Recall Copilot** parsing unstructured `reason_for_recall` & `code_info` lot numbers against a buyer's NDC formulary.
