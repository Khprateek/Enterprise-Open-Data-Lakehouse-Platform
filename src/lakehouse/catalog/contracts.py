"""Schema contract loader, Spark StructType builder, and additive Iceberg schema evolution."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    ArrayType,
    BooleanType,
    DateType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from ..config import CONTRACTS_DIR

_TYPE_MAP = {
    "string": StringType(),
    "int": IntegerType(),
    "bigint": LongType(),
    "double": DoubleType(),
    "boolean": BooleanType(),
    "date": DateType(),
    "timestamp": TimestampType(),
    "array<string>": ArrayType(StringType()),
}

_SQL_TYPE_MAP = {
    "string": "STRING",
    "int": "INT",
    "bigint": "BIGINT",
    "double": "DOUBLE",
    "boolean": "BOOLEAN",
    "date": "DATE",
    "timestamp": "TIMESTAMP",
    "array<string>": "ARRAY<STRING>",
}


@dataclass(frozen=True)
class FieldContract:
    name: str
    type_name: str
    required: bool = False
    pii: bool = False
    allowed_values: tuple[str, ...] = ()


@dataclass(frozen=True)
class SchemaContract:
    name: str
    version: str
    table: str
    primary_key: tuple[str, ...]
    fields: tuple[FieldContract, ...]
    scd2_tracked_columns: tuple[str, ...] = ()
    partition_by: str | None = None
    zorder_by: tuple[str, ...] = ()

    def raw_spark_schema(self, include_corrupt_record: bool = True) -> StructType:
        """Build a permissive StructType (strings for dates so malformed dates route cleanly to DLQ)."""
        spark_fields = []
        for f in self.fields:
            dtype = StringType() if f.type_name in {"date", "timestamp"} else _TYPE_MAP[f.type_name]
            spark_fields.append(StructField(f.name, dtype, nullable=True))
        if include_corrupt_record:
            spark_fields.append(StructField("_corrupt_record", StringType(), nullable=True))
        return StructType(spark_fields)

    def pii_fields(self) -> list[str]:
        return [f.name for f in self.fields if f.pii]

    def required_fields(self) -> list[FieldContract]:
        return [f for f in self.fields if f.required]


def load_schema_contract(name: str, contracts_dir: Path | None = None) -> SchemaContract:
    """Load a YAML schema contract by stem name (e.g. 'drug_disruptions')."""
    base = contracts_dir or (CONTRACTS_DIR / "schemas")
    path = base / f"{name}.yaml"
    if not path.is_file():
        raise FileNotFoundError(f"Schema contract not found: {path}")

    raw: dict[str, Any] = yaml.safe_load(path.read_text(encoding="utf-8"))
    fields = tuple(
        FieldContract(
            name=item["name"],
            type_name=item["type"].lower(),
            required=bool(item.get("required", False)),
            pii=bool(item.get("pii", False)),
            allowed_values=tuple(item.get("allowed_values", ())),
        )
        for item in raw["fields"]
    )
    for f in fields:
        if f.type_name not in _TYPE_MAP:
            raise ValueError(f"Unsupported type {f.type_name!r} in contract {name!r}")

    return SchemaContract(
        name=raw["name"],
        version=str(raw["version"]),
        table=raw["table"],
        primary_key=tuple(raw.get("primary_key", ())),
        fields=fields,
        scd2_tracked_columns=tuple(raw.get("scd2_tracked_columns", ())),
        partition_by=raw.get("partition_by"),
        zorder_by=tuple(raw.get("zorder_by", ())),
    )


def evolve_iceberg_table_additive(
    spark: SparkSession, table: str, contract: SchemaContract
) -> list[str]:
    """
    Safely apply additive Iceberg schema evolution:
    adds new optional columns present in the YAML contract that are missing in the Iceberg table.
    Never drops or narrows existing columns (breaking changes are rejected).
    """
    if not spark.catalog.tableExists(table):
        return []

    existing = {field.name.lower() for field in spark.table(table).schema}
    added: list[str] = []
    for f in contract.fields:
        col_name = f"{f.name}_token" if f.pii else f.name
        if col_name.lower() not in existing:
            if f.required:
                raise ValueError(
                    f"Breaking schema evolution blocked on {table}: "
                    f"cannot add required column {col_name!r} without backfill."
                )
            sql_type = "STRING" if f.pii else _SQL_TYPE_MAP[f.type_name]
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({col_name} {sql_type})")
            added.append(col_name)
    return added


def ensure_iceberg_columns(
    spark: SparkSession, table: str, columns: list[tuple[str, str]]
) -> list[str]:
    """Safely add derived/conformed columns to an existing Iceberg table if missing."""
    if not spark.catalog.tableExists(table):
        return []
    existing = {field.name.lower() for field in spark.table(table).schema}
    added: list[str] = []
    for col_name, sql_type in columns:
        if col_name.lower() not in existing:
            spark.sql(f"ALTER TABLE {table} ADD COLUMNS ({col_name} {sql_type})")
            added.append(col_name)
    return added
