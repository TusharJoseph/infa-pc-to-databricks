"""Delta table helpers with run metadata."""
from __future__ import annotations

from typing import Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TECH_COLS = ("_run_id", "_load_ts")


def fqn(catalog: str, schema: str, table: str) -> str:
    return f"`{catalog}`.`{schema}`.`{table}`"


def with_run_meta(df: DataFrame, run_id: str) -> DataFrame:
    return df.withColumn("_run_id", F.lit(run_id)).withColumn("_load_ts", F.current_timestamp())


def write_table(df: DataFrame, table: str, run_id: str, mode: str = "overwrite",
                partition_by: Sequence[str] | None = None) -> int:
    """Write a DataFrame to a Delta table. ``mode='overwrite'`` replaces data but keeps the table
    (equivalent of Informatica *Truncate target table option*). Returns rows written."""
    out = with_run_meta(df, run_id)
    w = out.write.format("delta").mode(mode).option("overwriteSchema", "false")
    if partition_by:
        w = w.partitionBy(*partition_by)
    w.saveAsTable(table)
    spark = df.sparkSession
    return _last_write_rows(spark, table)


def _last_write_rows(spark: SparkSession, table: str) -> int:
    try:
        h = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("operationMetrics").first()
        m = h[0] if h else {}
        return int(m.get("numOutputRows") or m.get("numTargetRowsInserted") or 0)
    except Exception:
        return -1


def merge_data_driven(df: DataFrame, table: str, keys: Sequence[str], run_id: str,
                      flag_col: str = "_dd_flag", rejects_table: str | None = None,
                      update_else_insert: bool = False) -> dict[str, int]:
    """Apply Update Strategy flags (0 insert, 1 update, 2 delete, 3 reject) with one Delta MERGE.

    update_else_insert mirrors the session target option *Update else Insert*: rows flagged
    DD_UPDATE that do not match are inserted.
    Rejected rows (flag 3) are appended to ``rejects_table`` if given.

    Differences from PowerCenter to be aware of: a DD_INSERT row whose key already exists would be a
    PK-violation row error in Oracle; here it is ignored. Detect it beforehand if it matters
    (anti-join on keys) and route those rows to rejects.
    """
    from delta.tables import DeltaTable  # available on Databricks runtimes

    spark = df.sparkSession
    src = with_run_meta(df, run_id)
    if rejects_table:
        src.filter(F.col(flag_col) == 3).drop(flag_col).write.format("delta").mode("append").saveAsTable(rejects_table)
    src = src.filter(F.col(flag_col) != 3)

    on = " AND ".join(f"t.`{k}` <=> s.`{k}`" for k in keys)
    cols = [c for c in src.columns if c != flag_col]
    set_map = {f"`{c}`": f"s.`{c}`" for c in cols}
    insert_cond = "s._dd_flag = 0" + (" OR s._dd_flag = 1" if update_else_insert else "")
    insert_cond = insert_cond.replace("_dd_flag", flag_col)

    (DeltaTable.forName(spark, table).alias("t")
        .merge(src.alias("s"), on)
        .whenMatchedUpdate(condition=f"s.{flag_col} = 1", set=set_map)
        .whenMatchedDelete(condition=f"s.{flag_col} = 2")
        .whenNotMatchedInsert(condition=insert_cond, values=set_map)
        .execute())
    m = spark.sql(f"DESCRIBE HISTORY {table} LIMIT 1").select("operationMetrics").first()[0]
    return {k: int(v) for k, v in m.items() if k.startswith("numTargetRows")}
