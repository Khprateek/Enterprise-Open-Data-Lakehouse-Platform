"""
Deterministic PII Tokenization & Dynamic Masking Helpers.

Both pure-Python (`deterministic_token`) and native Spark JVM (`tokenize_spark_column`)
compute identical salted SHA-256 tokens (`tok_<24-hex>`) with zero Python UDF overhead.
"""

from __future__ import annotations

import hashlib

from pyspark.sql import Column
from pyspark.sql.functions import col, concat, lit, lower, sha2, substring, trim, when


def deterministic_token(raw_value: str | None, salt: str) -> str | None:
    """Compute a deterministic, irreversible-without-vault token matching Spark's JVM expression."""
    if raw_value is None:
        return None
    normalized = raw_value.strip().lower()
    if not normalized:
        return None
    digest = hashlib.sha256(f"{salt}:{normalized}".encode("utf-8")).hexdigest()[:24]
    return f"tok_{digest}"


def tokenize_spark_column(column_name: str, salt: str) -> Column:
    """Native JVM Spark expression producing the exact same token as `deterministic_token`."""
    normalized = trim(lower(col(column_name).cast("string")))
    return when(
        col(column_name).isNotNull() & (normalized != ""),
        concat(lit("tok_"), substring(sha2(concat(lit(salt), lit(":"), normalized), 256), 1, 24)),
    ).otherwise(lit(None).cast("string"))


def mask_value(raw_value: str | None, visible_prefix: int = 2) -> str | None:
    """Return a partially redacted string for non-privileged display."""
    if raw_value is None:
        return None
    cleaned = raw_value.strip()
    if len(cleaned) <= visible_prefix:
        return "***"
    return f"{cleaned[:visible_prefix]}***"
