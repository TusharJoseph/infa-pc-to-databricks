"""Reconciliation between a legacy output (Oracle table written by PowerCenter) and the new output."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Sequence

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, FloatType, StringType, TimestampType, DateType

from .io_delta import TECH_COLS


@dataclass
class Check:
    level: str
    name: str
    legacy: str
    new: str
    passed: bool
    detail: str = ""


def normalise(df: DataFrame, decimals: int | None = None) -> DataFrame:
    """Lower-case names, drop technical cols, rtrim strings, '' → NULL, timestamps to seconds."""
    df = df.toDF(*[c.lower() for c in df.columns]).drop(*TECH_COLS)
    for f in df.schema.fields:
        c = F.col(f.name)
        if isinstance(f.dataType, StringType):
            df = df.withColumn(f.name, F.when(F.rtrim(c) == "", None).otherwise(F.rtrim(c)))
        elif isinstance(f.dataType, (TimestampType, DateType)):
            df = df.withColumn(f.name, F.date_trunc("second", c.cast("timestamp")))
        elif decimals is not None and isinstance(f.dataType, (DecimalType, DoubleType, FloatType)):
            df = df.withColumn(f.name, F.round(c.cast("double"), decimals))
    return df


def row_hash(df: DataFrame, cols: Sequence[str]) -> DataFrame:
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("~")) for c in cols]
    return df.withColumn("_row_hash", F.sha2(F.concat_ws("|", *parts), 256))


def compare(legacy: DataFrame, new: DataFrame, keys: Sequence[str], numeric_cols: Sequence[str] = (),
            tolerance: float = 0.0, decimals: int | None = 6, sample: int = 20) -> list[Check]:
    """Run L1–L4 checks (docs/07). Returns a list of Check; nothing is raised."""
    keys = [k.lower() for k in keys]
    a, b = normalise(legacy, decimals), normalise(new, decimals)
    common = [c for c in a.columns if c in set(b.columns)]
    checks: list[Check] = []

    ca, cb = a.count(), b.count()
    checks.append(Check("L1", "row_count", str(ca), str(cb), ca == cb))

    only_a = a.select(*keys).exceptAll(b.select(*keys))
    only_b = b.select(*keys).exceptAll(a.select(*keys))
    na, nb = only_a.count(), only_b.count()
    checks.append(Check("L2", "keys_only_in_legacy", str(na), "0", na == 0,
                        str([r.asDict() for r in only_a.limit(sample).collect()]) if na else ""))
    checks.append(Check("L2", "keys_only_in_new", "0", str(nb), nb == 0,
                        str([r.asDict() for r in only_b.limit(sample).collect()]) if nb else ""))

    for col in [c.lower() for c in numeric_cols]:
        ra = a.agg(F.sum(col).cast("double")).first()[0] or 0.0
        rb = b.agg(F.sum(col).cast("double")).first()[0] or 0.0
        checks.append(Check("L3", f"sum_{col}", repr(ra), repr(rb), abs(ra - rb) <= tolerance))

    value_cols = [c for c in common if c not in keys]
    ha = row_hash(a, value_cols).select(*keys, "_row_hash")
    hb = row_hash(b, value_cols).select(*keys, F.col("_row_hash").alias("_row_hash_new"))
    mism = ha.join(hb, keys, "inner").filter(F.col("_row_hash") != F.col("_row_hash_new"))
    nm = mism.count()
    checks.append(Check("L4", "row_hash_mismatch", "0", str(nm), nm == 0,
                        str([r.asDict() for r in mism.select(*keys).limit(sample).collect()]) if nm else ""))
    return checks
