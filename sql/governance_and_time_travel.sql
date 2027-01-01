-- =============================================================================
-- Lakehouse Governance, Privacy Audits, DLQ Quarantine & Iceberg Time-Travel
-- Engine: Spark SQL / Embedded DuckDB over Apache Iceberg + Project Nessie
-- =============================================================================

-- 1. Inspect Quarantined Poison-Pill Records in DLQ
SELECT
    contract_name,
    error_reason,
    replayed,
    COUNT(*) AS quarantined_rows
FROM nessie.quarantine.dlq_events
GROUP BY contract_name, error_reason, replayed
ORDER BY quarantined_rows DESC;

-- 2. Verify Tokenized PII in Silver (Raw values live exclusively in governance.pii_token_vault)
SELECT
    event_id,
    recalling_firm,
    firm_address_token,
    firm_state
FROM nessie.silver.fact_disruptions
WHERE firm_address_token IS NOT NULL
LIMIT 10;

-- 3. Inspect Nessie / Iceberg Atomic Snapshot Commit Log (Spark SQL)
SELECT
    committed_at,
    snapshot_id,
    parent_id,
    operation,
    summary['total-records'] AS total_records,
    summary['added-data-files'] AS added_files
FROM nessie.gold.mart_disruption_command_center.snapshots
ORDER BY committed_at DESC
LIMIT 10;

-- 4. Inspect Physical Z-Ordered ZSTD Parquet Layout (Spark SQL)
SELECT
    file_path,
    file_format,
    record_count,
    file_size_in_bytes
FROM nessie.gold.mart_disruption_command_center.files
LIMIT 10;

-- 5. Zero-Copy Time-Travel Query (replace <SNAPSHOT_ID> from query 3)
-- SELECT COUNT(*) FROM nessie.gold.mart_disruption_command_center VERSION AS OF <SNAPSHOT_ID>;
