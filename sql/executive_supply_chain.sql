-- =============================================================================
-- Executive Pharmaceutical Supply Chain Analytics (Spark SQL / Embedded DuckDB)
-- For `python cli.py query <namespace.table> --sql "..."`, replace table with `tbl`.
-- =============================================================================

-- 1. Live Disruption Command Center: Critical Class I Recalls & Active Shortages
SELECT
    event_date,
    severity_tier,
    source_type,
    classification,
    product_ndc,
    generic_name,
    manufacturer_name,
    firm_disruption_count_90d,
    reason_for_disruption
FROM nessie.gold.mart_disruption_command_center
WHERE severity_tier IN ('CRITICAL', 'HIGH')
ORDER BY event_date DESC, firm_disruption_count_90d DESC
LIMIT 25;

-- 2. Repeat-Offender Manufacturer Risk Ranking
SELECT
    manufacturer_name,
    COUNT(*) AS total_disruptions,
    SUM(CASE WHEN classification = 'Class I' THEN 1 ELSE 0 END) AS class_1_recalls,
    SUM(CASE WHEN source_type = 'SHORTAGE' THEN 1 ELSE 0 END) AS active_shortages,
    MAX(event_date) AS latest_disruption_date
FROM nessie.gold.mart_disruption_command_center
GROUP BY manufacturer_name
ORDER BY class_1_recalls DESC, total_disruptions DESC
LIMIT 20;

-- 3. SCD Type 2 Audit: Drug Products with Multiple Historical Catalog Revisions
SELECT
    product_ndc,
    COUNT(*) AS version_count,
    MIN(effective_from) AS first_seen,
    MAX(effective_from) AS latest_change
FROM nessie.silver.dim_drug_products
GROUP BY product_ndc
HAVING COUNT(*) > 1
ORDER BY version_count DESC
LIMIT 20;
