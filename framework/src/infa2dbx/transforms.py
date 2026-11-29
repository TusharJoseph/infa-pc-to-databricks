"""Reusable PowerCenter transformation patterns."""
from __future__ import annotations

from typing import Literal, Sequence

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

LookupPolicy = Literal["Use First Value", "Use Last Value", "Use Any Value", "Report Error", "Return All"]

_ROW_ID = "__infa_row_id"
_OPS = {"=": "__eq__", "!=": "__ne__", "<>": "__ne__", "<": "__lt__", "<=": "__le__", ">": "__gt__", ">=": "__ge__"}


def lookup(
    df_in: DataFrame,
    df_lkp: DataFrame,
    condition: Sequence[tuple[str, str, str]],
    return_cols: Sequence[str],
    policy: LookupPolicy = "Use Any Value",
    order_by: Sequence[str] | None = None,
    broadcast: bool = True,
    prefix: str = "",
) -> DataFrame:
    """Connected lookup with Informatica multiple-match semantics.

    condition    [(input_col, op, lookup_col), ...]; ops = != <> < <= > >= (ANDed, like the Lookup condition)
    return_cols  lookup columns to return (renamed with ``prefix`` if given to avoid clashes)
    policy       Lookup policy on multiple match
    order_by     ordering that defines First/Last. Informatica's cached-lookup default is ORDER BY all
                 lookup ports in port order — pass them in that order. Defaults to the condition columns
                 then return columns.
    No match → NULLs (left join), as in Informatica.
    """
    lkp_cols = list(dict.fromkeys([c for _, _, c in condition] + list(return_cols) + list(order_by or [])))
    lkp = df_lkp.select(*[F.col(c).alias(f"__lkp_{c}") for c in lkp_cols])
    order = [f"__lkp_{c}" for c in (order_by or [c for _, _, c in condition] + list(return_cols))]
    equi = all(op == "=" for _, op, _ in condition)

    # Fast path: equality-only and single-value policy → dedupe the lookup side before joining.
    if equi and policy in ("Use First Value", "Use Last Value", "Use Any Value"):
        keys = [f"__lkp_{c}" for _, _, c in condition]
        if policy == "Use Any Value":
            lkp = lkp.dropDuplicates(keys)
        else:
            sort = [F.col(c).asc_nulls_first() if policy == "Use First Value" else F.col(c).desc_nulls_last() for c in order]
            w = Window.partitionBy(*keys).orderBy(*sort)
            lkp = lkp.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn")
        cond = _join_cond(condition)
        joined = df_in.join(F.broadcast(lkp) if broadcast else lkp, cond, "left")
        return _finish(joined, lkp_cols, return_cols, prefix)

    # General path: tag input rows, join, then resolve multiple matches per input row.
    tagged = df_in.withColumn(_ROW_ID, F.monotonically_increasing_id())
    joined = tagged.join(F.broadcast(lkp) if broadcast else lkp, _join_cond(condition), "left")
    if policy == "Return All":
        return _finish(joined.drop(_ROW_ID), lkp_cols, return_cols, prefix)
    if policy == "Report Error":
        dup = joined.groupBy(_ROW_ID).count().filter("count > 1").limit(1).count()
        if dup:
            raise ValueError("Lookup returned multiple rows for an input row (policy = Report Error)")
        return _finish(joined.drop(_ROW_ID), lkp_cols, return_cols, prefix)
    sort = [F.col(c).asc_nulls_first() if policy != "Use Last Value" else F.col(c).desc_nulls_last() for c in order]
    w = Window.partitionBy(_ROW_ID).orderBy(*sort)
    resolved = joined.withColumn("__rn", F.row_number().over(w)).filter("__rn = 1").drop("__rn", _ROW_ID)
    return _finish(resolved, lkp_cols, return_cols, prefix)


def _join_cond(condition: Sequence[tuple[str, str, str]]) -> Column:
    parts = [getattr(F.col(i), _OPS[op])(F.col(f"__lkp_{l}")) for i, op, l in condition]
    out = parts[0]
    for p in parts[1:]:
        out = out & p
    return out


def _finish(df: DataFrame, lkp_cols: Sequence[str], return_cols: Sequence[str], prefix: str) -> DataFrame:
    for c in return_cols:
        df = df.withColumn(f"{prefix}{c}", F.col(f"__lkp_{c}"))
    return df.drop(*[f"__lkp_{c}" for c in lkp_cols])


def route(df: DataFrame, groups: dict[str, Column], default_group: str | None = "DEFAULT") -> dict[str, DataFrame]:
    """Router: each output group gets every row whose condition is TRUE (groups are NOT exclusive).
    The default group gets rows for which no condition is TRUE (NULL counts as not TRUE)."""
    out = {name: df.filter(F.coalesce(cond, F.lit(False))) for name, cond in groups.items()}
    if default_group:
        any_true = F.lit(False)
        for cond in groups.values():
            any_true = any_true | F.coalesce(cond, F.lit(False))
        out[default_group] = df.filter(~any_true)
    return out


DD_INSERT, DD_UPDATE, DD_DELETE, DD_REJECT = 0, 1, 2, 3


def flag_rows(df: DataFrame, flag: Column | int, col_name: str = "_dd_flag") -> DataFrame:
    """Update Strategy: attach the DD_* flag. Use io_delta.merge_data_driven() to apply it."""
    return df.withColumn(col_name, flag if isinstance(flag, Column) else F.lit(flag))


def assign_sequence(df: DataFrame, col_name: str, start_with: int, order_cols: Sequence[str] | None = None) -> DataFrame:
    """Sequence Generator NEXTVAL replacement: contiguous values from ``start_with``.

    Uses a global window (single partition) — fine up to tens of millions of rows. For larger
    volumes prefer a Delta IDENTITY column, or zipWithIndex on the RDD.
    """
    order = [F.col(c) for c in order_cols] if order_cols else [F.monotonically_increasing_id()]
    w = Window.orderBy(*order)
    return df.withColumn(col_name, F.row_number().over(w) + F.lit(start_with - 1))


def agg_last(value_col: str, order_col: str) -> Column:
    """Aggregator non-aggregate output port: value from the last input row of the group.
    ``order_col`` must reproduce the input order (e.g. sorted-input key or source ROWNUM captured at ingest)."""
    return F.max_by(F.col(value_col), F.col(order_col))
