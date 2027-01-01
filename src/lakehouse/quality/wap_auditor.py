"""Declarative Write-Audit-Publish (WAP) data-quality auditor backed by YAML expectations."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql.functions import col

from ..catalog.nessie_wap import WapAuditError
from ..config import CONTRACTS_DIR


@dataclass(frozen=True)
class AuditResult:
    table: str
    check_name: str
    passed: bool
    details: str


def load_expectations(suite_name: str, expectations_dir: Path | None = None) -> dict[str, Any]:
    base = expectations_dir or (CONTRACTS_DIR / "expectations")
    path = base / f"{suite_name}.yaml"
    if not path.is_file():
        raise FileNotFoundError(f"Expectations file not found: {path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    return raw.get("tables", {})


def evaluate_table_expectations(
    spark: SparkSession,
    table: str,
    rules: dict[str, Any],
) -> list[AuditResult]:
    """Run all declarative YAML quality checks against a single table on the active branch."""
    df = spark.table(table)
    results: list[AuditResult] = []

    total_rows = df.count()
    min_rows = int(rules.get("min_rows", 0))
    results.append(
        AuditResult(
            table=table,
            check_name="min_rows",
            passed=total_rows >= min_rows,
            details=f"rows={total_rows} (min={min_rows})",
        )
    )

    for col_name in rules.get("not_null", []):
        null_cnt = df.filter(col(col_name).isNull()).count()
        results.append(
            AuditResult(
                table=table,
                check_name=f"not_null:{col_name}",
                passed=null_cnt == 0,
                details=f"null_count={null_cnt}",
            )
        )

    unique_cols = rules.get("unique", [])
    if unique_cols:
        dup_cnt = total_rows - df.select(*unique_cols).distinct().count()
        results.append(
            AuditResult(
                table=table,
                check_name=f"unique:{','.join(unique_cols)}",
                passed=dup_cnt == 0,
                details=f"duplicate_keys={dup_cnt}",
            )
        )

    unique_cond = rules.get("unique_when_current")
    if unique_cond:
        filtered = df.filter(unique_cond["filter"])
        cols = unique_cond["columns"]
        filtered_total = filtered.count()
        dup_cnt = filtered_total - filtered.select(*cols).distinct().count()
        results.append(
            AuditResult(
                table=table,
                check_name=f"unique_filtered:{','.join(cols)}",
                passed=dup_cnt == 0,
                details=f"active_rows={filtered_total}, duplicate_active_keys={dup_cnt}",
            )
        )

    for col_name, allowed in rules.get("allowed_values", {}).items():
        bad_cnt = df.filter(col(col_name).isNotNull() & (~col(col_name).isin(allowed))).count()
        results.append(
            AuditResult(
                table=table,
                check_name=f"allowed_values:{col_name}",
                passed=bad_cnt == 0,
                details=f"unexpected_values={bad_cnt}",
            )
        )

    return results


def run_wap_audits(
    spark: SparkSession,
    suite_name: str,
    tables: list[str] | None = None,
    expectations_dir: Path | None = None,
) -> list[AuditResult]:
    """Execute WAP expectation suite and raise WapAuditError if any assertion fails."""
    suite = load_expectations(suite_name, expectations_dir=expectations_dir)
    target_tables = tables or list(suite.keys())
    all_results: list[AuditResult] = []

    for table in target_tables:
        if table not in suite:
            continue
        all_results.extend(evaluate_table_expectations(spark, table, suite[table]))

    failures = [r for r in all_results if not r.passed]
    if failures:
        summary = "; ".join(f"{f.table} [{f.check_name}] ({f.details})" for f in failures)
        raise WapAuditError(f"WAP audit failed ({len(failures)} check(s)): {summary}")
    return all_results
