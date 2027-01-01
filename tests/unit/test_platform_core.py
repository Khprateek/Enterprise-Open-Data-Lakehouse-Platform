"""Fast pure-Python unit tests for config, contracts, Nessie WAP, governance, sources, and maintenance."""

from __future__ import annotations

import io
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import yaml

from jobs.bronze.stream_to_bronze import BRONZE_STREAMS
from jobs.maintenance.maintain_lakehouse import (
    TABLE_POLICIES,
    MaintenanceConfig,
    TablePolicy,
    build_maintenance_statements,
    check_nessie_single_branch_safe,
    run_maintenance,
)
from jobs.maintenance.run_gdpr_erasure import execute_gdpr_erasure, resolve_target_token
from lakehouse.catalog.contracts import (
    FieldContract,
    SchemaContract,
    evolve_iceberg_table_additive,
    load_schema_contract,
)
from lakehouse.catalog.nessie_wap import NessieWapClient
from lakehouse.config import get_config, load_project_env
from lakehouse.governance.tokenization import deterministic_token, mask_value
from lakehouse.spark import get_spark_session
from lakehouse.transforms.ndc import normalize_ndc_9, normalize_ndc_11
from sources.adapters.cms_nadac import normalize_nadac_record
from sources.adapters.openfda_disruptions import normalize_recall_record, normalize_shortage_record
from sources.adapters.openfda_faers import normalize_faers_record
from sources.adapters.openfda_ndc import normalize_ndc_record
from sources.ingest import SOURCES

PROJECT_ROOT = Path(__file__).resolve().parents[2]


class _FakeHttpResponse(io.BytesIO):
    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False


def test_config_and_r2_tls_spark_session():
    r2_env = {
        "S3_ENDPOINT": "https://acct123.r2.cloudflarestorage.com",
        "AWS_REGION": "auto",
        "AWS_ACCESS_KEY_ID": "r2-key",
        "AWS_SECRET_ACCESS_KEY": "r2-secret",
    }
    mock_conf = MagicMock()
    mock_conf.setAppName.return_value = mock_conf
    mock_conf.contains.return_value = False
    mock_builder = MagicMock()
    mock_builder.config.return_value = mock_builder

    with (
        patch.dict(os.environ, r2_env, clear=True),
        patch("lakehouse.spark.SparkConf", return_value=mock_conf),
        patch("lakehouse.spark.SparkSession.builder", mock_builder),
    ):
        cfg = get_config(env="cluster")
        assert cfg.s3_endpoint == "https://acct123.r2.cloudflarestorage.com"
        get_spark_session(env="cluster", app_name="TestWAP", nessie_ref="wap_test_01")

    set_calls = dict(call.args for call in mock_conf.set.call_args_list)
    assert set_calls["spark.sql.catalog.nessie.ref"] == "wap_test_01"
    assert set_calls["spark.sql.catalog.nessie.io-impl"] == "org.apache.iceberg.aws.s3.S3FileIO"
    assert set_calls["spark.hadoop.fs.s3a.connection.ssl.enabled"] == "true"
    assert set_calls["spark.hadoop.fs.s3.impl"] == "org.apache.hadoop.fs.s3a.S3AFileSystem"
    assert set_calls["spark.sql.extensions"].endswith("IcebergSparkSessionExtensions")


def test_load_project_env_preserves_existing_vars():
    with patch.dict(os.environ, {"NESSIE_REF": "custom-branch"}, clear=True):
        assert load_project_env(PROJECT_ROOT / ".env.example") is True
        assert os.environ["NESSIE_REF"] == "custom-branch"
        assert os.environ["S3_WAREHOUSE"] == "s3://warehouse"


def test_schema_contracts_and_additive_evolution():
    disruptions = load_schema_contract("drug_disruptions")
    ndc = load_schema_contract("ndc_products")

    assert disruptions.pii_fields() == ["firm_address"]
    assert "product_ndc" in ndc.primary_key
    assert "labeler_name" in ndc.scd2_tracked_columns

    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    f_existing = MagicMock()
    f_existing.name = "event_id"
    spark.table.return_value.schema = [f_existing]

    evolved_contract = SchemaContract(
        name="test",
        version="1.1.0",
        table="nessie.silver.test",
        primary_key=("event_id",),
        fields=(
            FieldContract("event_id", "string", required=True),
            FieldContract("new_optional_note", "string", required=False),
        ),
    )
    added = evolve_iceberg_table_additive(spark, "nessie.silver.test", evolved_contract)
    assert added == ["new_optional_note"]
    spark.sql.assert_called_once_with(
        "ALTER TABLE nessie.silver.test ADD COLUMNS (new_optional_note STRING)"
    )

    breaking_contract = SchemaContract(
        name="test",
        version="2.0.0",
        table="nessie.silver.test",
        primary_key=("event_id",),
        fields=(
            FieldContract("event_id", "string", required=True),
            FieldContract("breaking_req", "string", required=True),
        ),
    )
    with pytest.raises(ValueError, match="Breaking schema evolution blocked"):
        evolve_iceberg_table_additive(spark, "nessie.silver.test", breaking_contract)


def test_nessie_wap_branch_lifecycle():
    responses = [
        json.dumps({"name": "main", "type": "BRANCH", "hash": "h_main_1"}).encode(),
        json.dumps({"name": "wap_job_1", "type": "BRANCH", "hash": "h_main_1"}).encode(),
        json.dumps({"name": "wap_job_1", "type": "BRANCH", "hash": "h_wap_2"}).encode(),
        json.dumps({"name": "main", "type": "BRANCH", "hash": "h_main_1"}).encode(),
        json.dumps({"wasApplied": True}).encode(),
        json.dumps({"name": "wap_job_1", "type": "BRANCH", "hash": "h_wap_2"}).encode(),
        b"",
    ]
    with patch("urllib.request.urlopen", side_effect=[_FakeHttpResponse(r) for r in responses]):
        client = NessieWapClient("http://nessie:19120/api/v1")
        created = client.create_branch("wap_job_1", source_ref="main")
        assert created.name == "wap_job_1"
        merge_res = client.merge_branch("wap_job_1", into_branch="main")
        assert merge_res["wasApplied"] is True
        client.delete_branch("wap_job_1")


def test_tokenization_and_masking():
    t1 = deterministic_token("  123 Pharma Way ", "salt-xyz")
    t2 = deterministic_token("123 pharma way", "salt-xyz")
    assert t1 == t2
    assert t1 is not None and t1.startswith("tok_") and len(t1) == 28
    assert deterministic_token("   ", "salt-xyz") is None
    assert mask_value("Springfield", visible_prefix=3) == "Spr***"


def test_openfda_normalizers_idempotency():
    ndc_row = normalize_ndc_record(
        {
            "product_ndc": "0069-3060",
            "generic_name": "AZITHROMYCIN",
            "brand_name": "ZITHROMAX",
            "labeler_name": "Pfizer Laboratories",
            "route": ["ORAL"],
            "active_ingredients": [{"name": "AZITHROMYCIN", "strength": "250 mg/1"}],
            "packaging": [{"package_ndc": "0069-3060-75"}],
            "finished": True,
        }
    )
    assert ndc_row is not None
    assert ndc_row["product_ndc"] == "0069-3060"
    assert ndc_row["change_op"] == "UPSERT"
    assert "0069-3060-75" in ndc_row["packaging_ndcs"]

    recall_raw = {
        "recall_number": "D-0123-2026",
        "event_id": "99881",
        "status": "Ongoing",
        "classification": "Class I",
        "recalling_firm": "Acme Pharma LLC",
        "address_1": "500 Industrial Blvd",
        "city": "Newark",
        "state": "NJ",
        "country": "US",
        "recall_initiation_date": "20260315",
        "report_date": "20260322",
        "product_description": "Ibuprofen Tablets 200mg, NDC 0069-3060-75",
        "reason_for_recall": "Subpotent product",
    }
    r1 = normalize_recall_record(recall_raw)
    r2 = normalize_recall_record(recall_raw)
    assert r1["event_id"] == r2["event_id"]
    assert r1["source_type"] == "RECALL"
    assert r1["product_ndc"] == "0069-3060-75"
    assert r1["event_date"] == "2026-03-15"

    shortage = normalize_shortage_record(
        {
            "generic_name": "Sodium Chloride",
            "company_name": "Baxter",
            "status": "Current",
            "initial_posting_date": "01/15/2026",
            "shortage_reason": "Demand increase",
            "presentation": "0.9% IV Bag NDC 0338-0049-04",
        }
    )
    assert shortage["source_type"] == "SHORTAGE"
    assert shortage["product_ndc"] == "0338-0049-04"
    assert shortage["event_date"] == "2026-01-15"

    faers = normalize_faers_record(
        {
            "safetyreportid": "10001234",
            "receivedate": "20260401",
            "serious": "1",
            "occurcountry": "US",
            "primarysource": {"reportercountry": "US"},
            "patient": {
                "patientsex": "2",
                "patientonsetage": "54",
                "drug": [
                    {
                        "medicinalproduct": "IBUPROFEN",
                        "openfda": {"product_ndc": ["0069-3060"]},
                    }
                ],
                "reaction": [{"reactionmeddrapt": "Nausea"}],
            },
        }
    )
    assert faers is not None
    assert faers["safetyreportid"] == "10001234"
    assert faers["product_ndcs"] == ["0069-3060"]

    nadac = normalize_nadac_record(
        {
            "NDC": "0069306075",
            "NDC Description": "AZITHROMYCIN 250 MG TABLET",
            "NADAC_Per_Unit": "1.245",
            "Effective_Date": "04/01/2026",
            "Pricing_Unit": "EA",
            "OTC": "N",
            "Classification_for_Rate_Setting": "G",
        }
    )
    assert nadac is not None
    assert nadac["ndc"] == "0069306075"
    assert nadac["nadac_per_unit"] == 1.245
    assert nadac["effective_date"] == "2026-04-01"

    assert set(SOURCES.keys()) == {"ndc", "disruptions", "faers", "nadac", "rxnorm"}
    assert len(BRONZE_STREAMS) == 5


def test_unified_zorder_and_branch_safe_gc():
    now = datetime(2026, 12, 26, 12, 0, tzinfo=timezone.utc)
    z_stmts = build_maintenance_statements(
        TablePolicy("nessie.silver.fact_disruptions", zorder_columns=("product_ndc", "recalling_firm")),
        MaintenanceConfig(),
        run_gc=True,
        now_utc=now,
    )
    assert [name for name, _ in z_stmts] == [
        "expire_snapshots",
        "remove_orphan_files",
        "rewrite_data_files_zorder(product_ndc, recalling_firm)",
        "rewrite_manifests",
    ]
    assert "2026-12-23 12:00:00.000000" in z_stmts[1][1]
    assert "sort_order => 'zorder(product_ndc, recalling_firm)'" in z_stmts[2][1]

    b_stmts = build_maintenance_statements(
        TablePolicy("nessie.bronze.raw_disruptions"), MaintenanceConfig(), run_gc=False, now_utc=now
    )
    assert [name for name, _ in b_stmts] == ["rewrite_data_files_binpack", "rewrite_manifests"]

    with pytest.raises(ValueError, match="ORPHAN_RETENTION_HOURS"):
        with patch.dict(os.environ, {"ORPHAN_RETENTION_HOURS": "6"}, clear=True):
            MaintenanceConfig.from_env()

    multi_branch = json.dumps(
        {"references": [{"name": "main", "type": "BRANCH"}, {"name": "wap_failed_1", "type": "BRANCH"}]}
    ).encode()
    with patch("urllib.request.urlopen", return_value=_FakeHttpResponse(multi_branch)):
        safe, refs, _ = check_nessie_single_branch_safe("http://nessie:19120/api/v1")
    assert safe is False
    assert "wap_failed_1" in refs

    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    with patch(
        "jobs.maintenance.maintain_lakehouse.check_nessie_single_branch_safe",
        return_value=(False, ["main", "wap_failed_1"], "blocked"),
    ):
        failed = run_maintenance(
            spark,
            MaintenanceConfig(),
            "http://nessie:19120/api/v1",
            policies=(TablePolicy("nessie.bronze.raw_disruptions"),),
        )
        assert failed == []
        executed = [c.args[0] for c in spark.sql.call_args_list]
        assert not any("expire_snapshots" in s or "remove_orphan_files" in s for s in executed)
        assert any("rewrite_data_files" in s for s in executed)


def test_locked_5_container_docker_topology():
    compose_raw = (PROJECT_ROOT / "infra" / "docker-compose.yml").read_text(encoding="utf-8")
    parsed = yaml.safe_load(compose_raw)
    services = set(parsed["services"].keys())
    assert services == {"postgres", "kafka", "kafka-init", "s3", "nessie", "spark"}
    for forbidden in ("trino", "debezium", "redpanda", "airflow", "terraform"):
        assert forbidden not in compose_raw.lower()
    assert "org.apache.spark.deploy.master.Master" not in compose_raw
    assert (PROJECT_ROOT / "DECISIONS.md").is_file()


def test_new_silver_contracts_gdpr_and_maintenance_coverage():
    faers = load_schema_contract("faers_safety")
    nadac = load_schema_contract("nadac_pricing")
    rxnorm = load_schema_contract("rxnorm_map")

    assert faers.pii_fields() == ["patient_onset_age"]
    assert "nadac_per_unit" in nadac.scd2_tracked_columns
    assert "source_ndc" in rxnorm.primary_key

    tok = resolve_target_token(None, "54", "salt-123")
    assert tok == deterministic_token("54", "salt-123")
    assert resolve_target_token("tok_custom", None, "salt-123") == "tok_custom"
    with pytest.raises(ValueError):
        resolve_target_token(None, "   ", "salt-123")

    spark = MagicMock()
    spark.catalog.tableExists.return_value = True
    scrubbed = execute_gdpr_erasure(
        spark,
        tok,
        targets=(("nessie.silver.fact_safety_events", "patient_onset_age_token"),),
    )
    assert scrubbed == ["nessie.silver.fact_safety_events.patient_onset_age_token"]
    executed_sql = "\n".join(c.args[0] for c in spark.sql.call_args_list)
    assert "DELETE FROM nessie.governance.pii_token_vault" in executed_sql
    assert "UPDATE nessie.silver.fact_safety_events SET patient_onset_age_token = NULL" in executed_sql
    assert "INSERT INTO nessie.governance.gdpr_erasure_audit" in executed_sql

    policy_tables = {p.table for p in TABLE_POLICIES}
    for required_table in (
        "nessie.silver.fact_safety_events",
        "nessie.silver.dim_drug_pricing",
        "nessie.silver.dim_rxnorm_map",
        "nessie.gold.mart_safety_early_warning",
        "nessie.gold.mart_shortage_price_impact",
        "nessie.gold.mart_substitute_recommender",
    ):
        assert required_table in policy_tables


def test_hipaa_ndc11_and_ndc9_conformance():
    # Official FDA 10-digit -> HIPAA 11-digit (5-4-2) rules
    assert normalize_ndc_11("0003-0893-21") == "00003089321"  # 4-4-2
    assert normalize_ndc_11("11534-176-01") == "11534017601"  # 5-3-2
    assert normalize_ndc_11("11523-8259-3") == "11523825903"  # 5-4-1
    assert normalize_ndc_11("00003-0893-21") == "00003089321"  # 5-4-2
    assert normalize_ndc_11("00054063905") == "00054063905"  # 11-digit CMS NADAC
    assert normalize_ndc_11("0069306075") == "00069306075"  # 10-digit unhyphenated
    # 2-segment FDA product codes must NOT fabricate a package code
    assert normalize_ndc_11("0116-1060") is None
    assert normalize_ndc_11("63323-760") is None
    assert normalize_ndc_11("bad-ndc") is None
    assert normalize_ndc_11(None) is None

    # 9-digit product keys (5-4) align FDA product codes with CMS 11-digit package codes
    assert normalize_ndc_9("0003-0893-21") == "000030893"
    assert normalize_ndc_9("00003089321") == "000030893"
    assert normalize_ndc_9("0003-0893") == "000030893"  # 4-4
    assert normalize_ndc_9("63323-760") == "633230760"  # 5-3
    assert normalize_ndc_9("11523-8259") == "115238259"  # 5-4
    assert normalize_ndc_9("000540639") == "000540639"  # 9-digit
    assert normalize_ndc_9("  ") is None

