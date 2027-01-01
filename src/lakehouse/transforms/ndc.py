"""
HIPAA NDC-11 (5-4-2) and Product NDC-9 (5-4) Key Conformance Normalizer.

Standardizes US FDA 10-digit hyphenated NDCs (`4-4-2`, `5-3-2`, `5-4-1`) and 2-segment
product NDCs (`4-4`, `5-3`, `5-4`) into CMS/HIPAA conformed join keys:

  - `ndc_11` (11-digit package key, 5-4-2):
      - `0003-0893-21` (4-4-2) -> `00003089321`
      - `11534-176-01` (5-3-2) -> `11534017601`
      - `11523-8259-3` (5-4-1) -> `11523825903`
      - `00054063905`  (11d)   -> `00054063905`
      - `0116-1060`    (4-4)   -> NULL (package segment absent; never fabricated)

  - `ndc_9` (9-digit product key, 5-4):
      - Derived from the first 9 digits of `ndc_11` when present, OR normalized from
        2-segment FDA product codes (`0116-1060` -> `001161060`, `63323-760` -> `633230760`).

All PySpark helpers compile to pure Catalyst SQL expressions (zero Python UDF overhead).
"""

from __future__ import annotations

import re

from pyspark.sql import Column
from pyspark.sql import functions as F

_NDC_3SEG_REGEX = r"^[0-9]{4}-[0-9]{4}-[0-9]{2}$|^[0-9]{5}-[0-9]{3}-[0-9]{2}$|^[0-9]{5}-[0-9]{4}-[0-9]{1,2}$"
_NDC_2SEG_REGEX = r"^[0-9]{4}-[0-9]{4}$|^[0-9]{5}-[0-9]{3,4}$"
_NDC_11_DIGITS_REGEX = r"^[0-9]{11}$"
_NDC_10_DIGITS_REGEX = r"^[0-9]{10}$"
_NDC_9_DIGITS_REGEX = r"^[0-9]{9}$"

_RE_3SEG = re.compile(_NDC_3SEG_REGEX)
_RE_2SEG = re.compile(_NDC_2SEG_REGEX)
_RE_11D = re.compile(_NDC_11_DIGITS_REGEX)
_RE_10D = re.compile(_NDC_10_DIGITS_REGEX)
_RE_9D = re.compile(_NDC_9_DIGITS_REGEX)


def normalize_ndc_11(raw: str | None) -> str | None:
    """Convert an FDA/CMS NDC string into a HIPAA 11-digit (5-4-2) package key, or None."""
    if raw is None:
        return None
    s = raw.strip()
    if not s:
        return None
    if _RE_3SEG.match(s):
        seg1, seg2, seg3 = s.split("-")
        return f"{seg1.zfill(5)}{seg2.zfill(4)}{seg3.zfill(2)}"
    if _RE_11D.match(s):
        return s
    if _RE_10D.match(s):
        return s.zfill(11)
    return None


def normalize_ndc_9(raw: str | None) -> str | None:
    """Convert an FDA/CMS NDC string into a HIPAA 9-digit (5-4) product key, or None."""
    ndc11 = normalize_ndc_11(raw)
    if ndc11 is not None:
        return ndc11[:9]
    if raw is None:
        return None
    s = raw.strip()
    if not s:
        return None
    if _RE_2SEG.match(s):
        seg1, seg2 = s.split("-")
        return f"{seg1.zfill(5)}{seg2.zfill(4)}"
    if _RE_9D.match(s):
        return s
    return None


def _as_column(col_or_name: str | Column) -> Column:
    return F.col(col_or_name) if isinstance(col_or_name, str) else col_or_name


def ndc_to_hipaa_11_col(col_or_name: str | Column) -> Column:
    """Native Catalyst PySpark expression returning HIPAA 11-digit (5-4-2) NDC or NULL."""
    trimmed = F.trim(_as_column(col_or_name).cast("string"))
    parts = F.split(trimmed, "-")
    padded_3seg = F.concat(
        F.lpad(F.element_at(parts, 1), 5, "0"),
        F.lpad(F.element_at(parts, 2), 4, "0"),
        F.lpad(F.element_at(parts, 3), 2, "0"),
    )
    return (
        F.when(trimmed.isNull() | (trimmed == F.lit("")), F.lit(None).cast("string"))
        .when(trimmed.rlike(_NDC_3SEG_REGEX), padded_3seg)
        .when(trimmed.rlike(_NDC_11_DIGITS_REGEX), trimmed)
        .when(trimmed.rlike(_NDC_10_DIGITS_REGEX), F.lpad(trimmed, 11, "0"))
        .otherwise(F.lit(None).cast("string"))
    )


def ndc_to_product_9_col(col_or_name: str | Column) -> Column:
    """Native Catalyst PySpark expression returning HIPAA 9-digit (5-4) product NDC or NULL."""
    trimmed = F.trim(_as_column(col_or_name).cast("string"))
    ndc11 = ndc_to_hipaa_11_col(trimmed)
    parts = F.split(trimmed, "-")
    padded_2seg = F.concat(
        F.lpad(F.element_at(parts, 1), 5, "0"),
        F.lpad(F.element_at(parts, 2), 4, "0"),
    )
    return (
        F.when(ndc11.isNotNull(), F.substring(ndc11, 1, 9))
        .when(trimmed.rlike(_NDC_2SEG_REGEX), padded_2seg)
        .when(trimmed.rlike(_NDC_9_DIGITS_REGEX), trimmed)
        .otherwise(F.lit(None).cast("string"))
    )


def ndc_to_hipaa_11_sql(expr: str) -> str:
    """Return an inline Spark SQL CASE expression producing HIPAA 11-digit (5-4-2) NDC."""
    t = f"TRIM(CAST({expr} AS STRING))"
    return (
        f"CASE "
        f"WHEN {t} IS NULL OR {t} = '' THEN CAST(NULL AS STRING) "
        f"WHEN {t} RLIKE '{_NDC_3SEG_REGEX}' THEN CONCAT("
        f"LPAD(ELEMENT_AT(SPLIT({t}, '-'), 1), 5, '0'), "
        f"LPAD(ELEMENT_AT(SPLIT({t}, '-'), 2), 4, '0'), "
        f"LPAD(ELEMENT_AT(SPLIT({t}, '-'), 3), 2, '0')) "
        f"WHEN {t} RLIKE '{_NDC_11_DIGITS_REGEX}' THEN {t} "
        f"WHEN {t} RLIKE '{_NDC_10_DIGITS_REGEX}' THEN LPAD({t}, 11, '0') "
        f"ELSE CAST(NULL AS STRING) END"
    )


def ndc_to_product_9_sql(expr: str) -> str:
    """Return an inline Spark SQL CASE expression producing HIPAA 9-digit (5-4) product NDC."""
    t = f"TRIM(CAST({expr} AS STRING))"
    ndc11 = ndc_to_hipaa_11_sql(expr)
    return (
        f"CASE "
        f"WHEN ({ndc11}) IS NOT NULL THEN SUBSTRING(({ndc11}), 1, 9) "
        f"WHEN {t} RLIKE '{_NDC_2SEG_REGEX}' THEN CONCAT("
        f"LPAD(ELEMENT_AT(SPLIT({t}, '-'), 1), 5, '0'), "
        f"LPAD(ELEMENT_AT(SPLIT({t}, '-'), 2), 4, '0')) "
        f"WHEN {t} RLIKE '{_NDC_9_DIGITS_REGEX}' THEN {t} "
        f"ELSE CAST(NULL AS STRING) END"
    )
