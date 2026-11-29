"""Informatica expression-language shims for PySpark.

Each function reproduces the PowerCenter behaviour (as documented in the Transformation Language
Reference) closely enough for reconciliation. Where behaviour depends on session settings, the
docstring says so. Use these instead of hand-written equivalents so semantics stay consistent.
"""
from __future__ import annotations

import re
from typing import Any

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

ColumnOrName = Column | str


def _c(x: ColumnOrName) -> Column:
    return F.col(x) if isinstance(x, str) else x


def _lit(x: Any) -> Column:
    return x if isinstance(x, Column) else F.lit(x)


# --------------------------------------------------------------------------- conditionals
def iif(condition: Column, value_if_true: Any, value_if_false: Any = None) -> Column:
    """IIF(cond, a [, b]). A NULL condition is treated as FALSE (same as Informatica).

    Informatica returns 0 / '' / NULL by datatype when the false value is omitted; we return NULL —
    pass the false value explicitly when the port datatype default matters.
    """
    return F.when(condition, _lit(value_if_true)).otherwise(_lit(value_if_false))


def decode(value: ColumnOrName, *search_result_default: Any) -> Column:
    """DECODE(value, s1, r1, s2, r2, ..., [default]).

    Uses null-safe equality (NULL matches NULL, as Oracle DECODE does). First match wins.
    """
    args = list(search_result_default)
    default = args.pop() if len(args) % 2 == 1 else None
    v = _c(value)
    expr: Column | None = None
    for s, r in zip(args[0::2], args[1::2]):
        cond = v.eqNullSafe(_lit(s))
        expr = F.when(cond, _lit(r)) if expr is None else expr.when(cond, _lit(r))
    if expr is None:
        return _lit(default)
    return expr.otherwise(_lit(default))


# --------------------------------------------------------------------------- strings
def infa_substr(col: ColumnOrName, start: int | Column, length: int | Column | None = None) -> Column:
    """SUBSTR(string, start [, length]). start 0 is treated as 1; negative counts from the end.
    A length <= 0 returns an empty string (later turned to NULL by Oracle on write)."""
    c = _c(col)
    s = _lit(start)
    s = F.when(s == 0, F.lit(1)).otherwise(s)
    return _substr_expr(c, s, None if length is None else _lit(length))


def _substr_expr(c: Column, s: Column, ln: Column | None) -> Column:
    # Column-based substring: Column.substr accepts Columns for both args.
    if ln is None:
        ln = F.length(c)
    return F.when(ln <= 0, F.lit("")).otherwise(c.substr(s, ln))


def infa_instr(col: ColumnOrName, search: str, start: int = 1) -> Column:
    """INSTR(string, search [, start]) — occurrence > 1 is not supported here; flag it in the spec."""
    if start == 0:
        start = 1
    if start < 0:
        raise NotImplementedError("Negative INSTR start (search backwards) — implement case by case")
    return F.locate(search, _c(col), start)


def infa_ltrim(col: ColumnOrName, trim_set: str | None = None) -> Column:
    """LTRIM(string [, trim_set]) — trims any of the characters in trim_set (default: spaces)."""
    if trim_set is None:
        return F.ltrim(_c(col))
    return F.regexp_replace(_c(col), "^[" + re.escape(trim_set) + "]+", "")


def infa_rtrim(col: ColumnOrName, trim_set: str | None = None) -> Column:
    """RTRIM(string [, trim_set])."""
    if trim_set is None:
        return F.rtrim(_c(col))
    return F.regexp_replace(_c(col), "[" + re.escape(trim_set) + "]+$", "")


def is_spaces(col: ColumnOrName) -> Column:
    """IS_SPACES(value): TRUE when the value consists only of spaces. NULL input → NULL."""
    c = _c(col)
    return F.when(c.isNull(), F.lit(None)).otherwise(F.rtrim(c) == F.lit(""))


def is_number(col: ColumnOrName) -> Column:
    """IS_NUMBER(value): leading/trailing spaces allowed; sign, decimals and exponent allowed."""
    return F.trim(_c(col)).rlike(r"^[+-]?(\d+\.?\d*|\.\d+)([eEdD][+-]?\d+)?$")


def oracle_concat(*cols: ColumnOrName) -> Column:
    """Oracle ``||`` / Informatica CONCAT: NULLs are treated as empty; all-NULL/empty yields NULL."""
    joined = F.concat_ws("", *[_c(c) for c in cols])
    return F.when(joined == "", F.lit(None).cast(StringType())).otherwise(joined)


def oracle_empty_as_null(df: DataFrame, columns: list[str] | None = None) -> DataFrame:
    """Turn '' into NULL on string columns — Oracle stores empty strings as NULL."""
    targets = columns or [f.name for f in df.schema.fields if isinstance(f.dataType, StringType)]
    for name in targets:
        df = df.withColumn(name, F.when(F.col(name) == "", F.lit(None).cast(StringType())).otherwise(F.col(name)))
    return df


# --------------------------------------------------------------------------- dates
# Longest tokens first so e.g. HH24 is consumed before HH, MONTH before MON before MM.
_DATE_TOKENS: list[tuple[str, str]] = [
    ("HH24", "HH"), ("HH12", "hh"), ("MONTH", "MMMM"), ("YYYY", "yyyy"), ("SSSSS", None),  # seconds since midnight: unsupported
    ("RRRR", "yyyy"), ("MON", "MMM"), ("DAY", "EEEE"), ("YYY", "yyy"), ("NS", "SSSSSSSSS"),
    ("US", "SSSSSS"), ("MS", "SSS"), ("YY", "yy"), ("RR", "yy"), ("MM", "MM"), ("DD", "dd"),
    ("DY", "EEE"), ("HH", "hh"), ("MI", "mm"), ("SS", "ss"), ("AM", "a"), ("PM", "a"),
    ("A.M.", "a"), ("P.M.", "a"), ("J", None), ("Q", None), ("W", None), ("WW", None), ("DDD", "DDD"),
    ("D", None), ("Y", None),
]
_DATE_TOKENS.sort(key=lambda t: -len(t[0]))


def infa_to_spark_datefmt(fmt: str) -> str:
    """Translate an Informatica/Oracle date format string to a Spark datetime pattern.

    Literal text in double quotes is kept (quoted with single quotes for Spark). Separators pass
    through. Unsupported tokens (J, Q, W, SSSSS) raise ValueError so they are flagged, not guessed.
    """
    out: list[str] = []
    i, u = 0, fmt.upper()
    while i < len(fmt):
        ch = fmt[i]
        if ch == '"':
            j = fmt.index('"', i + 1)
            out.append("'" + fmt[i + 1 : j].replace("'", "''") + "'")
            i = j + 1
            continue
        for tok, rep in _DATE_TOKENS:
            if u.startswith(tok, i):
                if rep is None:
                    raise ValueError(f"Date format token {tok!r} has no Spark equivalent: {fmt!r}")
                out.append(rep)
                i += len(tok)
                break
        else:
            if ch.isalpha():
                out.append("'" + ch + "'")
            else:
                out.append(ch)
            i += 1
    return "".join(out)


INFA_DEFAULT_DATE_FORMAT = "MM/DD/YYYY HH24:MI:SS"


def infa_to_date(col: ColumnOrName, fmt: str = INFA_DEFAULT_DATE_FORMAT) -> Column:
    """TO_DATE(string [, format]) → TIMESTAMP. Unparseable values become NULL here; in Informatica they
    are row errors — compare ``input IS NOT NULL AND result IS NULL`` to route them to rejects."""
    return F.to_timestamp(_c(col), infa_to_spark_datefmt(fmt))


def infa_to_char_date(col: ColumnOrName, fmt: str = INFA_DEFAULT_DATE_FORMAT) -> Column:
    """TO_CHAR(date [, format])."""
    return F.date_format(_c(col), infa_to_spark_datefmt(fmt))


_TRUNC_UNITS = {
    "Y": "year", "YY": "year", "YYY": "year", "YYYY": "year", "YEAR": "year",
    "MM": "month", "MON": "month", "MONTH": "month",
    "D": "day", "DD": "day", "DDD": "day", "DY": "day", "DAY": "day",
    "HH": "hour", "HH12": "hour", "HH24": "hour",
    "MI": "minute",
    "Q": "quarter",
}


def infa_trunc_date(col: ColumnOrName, part: str = "DD") -> Column:
    """TRUNC(date, format) → TIMESTAMP truncated to the unit."""
    unit = _TRUNC_UNITS.get(part.upper())
    if unit is None:
        raise ValueError(f"Unsupported TRUNC date part {part!r}")
    return F.date_trunc(unit, _c(col))


def add_to_date(col: ColumnOrName, part: str, amount: int | Column) -> Column:
    """ADD_TO_DATE(date, format, amount)."""
    p = part.upper()
    c, a = _c(col), _lit(amount)
    if p in ("Y", "YY", "YYY", "YYYY"):
        return F.add_months(c, a * 12).cast("timestamp") + (c - F.date_trunc("day", c))
    if p in ("MM", "MON", "MONTH"):
        return F.add_months(c, a).cast("timestamp") + (c - F.date_trunc("day", c))
    seconds = {"D": 86400, "DD": 86400, "DDD": 86400, "DY": 86400, "DAY": 86400,
               "HH": 3600, "HH12": 3600, "HH24": 3600, "MI": 60, "SS": 1}.get(p)
    if seconds is None:
        raise ValueError(f"Unsupported ADD_TO_DATE part {part!r}")
    return (c.cast("double") + a * seconds).cast("timestamp")


def date_diff(d1: ColumnOrName, d2: ColumnOrName, part: str) -> Column:
    """DATE_DIFF(date1, date2, format): date1 - date2 in the unit, fractional (DOUBLE)."""
    p = part.upper()
    a, b = _c(d1), _c(d2)
    if p in ("MM", "MON", "MONTH"):
        return F.months_between(a, b, roundOff=False)
    if p in ("Y", "YY", "YYY", "YYYY"):
        return F.months_between(a, b, roundOff=False) / 12
    seconds = {"D": 86400, "DD": 86400, "DDD": 86400, "DY": 86400, "DAY": 86400,
               "HH": 3600, "HH12": 3600, "HH24": 3600, "MI": 60, "SS": 1}.get(p)
    if seconds is None:
        raise ValueError(f"Unsupported DATE_DIFF part {part!r}")
    return (a.cast("double") - b.cast("double")) / seconds
