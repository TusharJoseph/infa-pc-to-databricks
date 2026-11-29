"""Persistent mapping variables (SETMAXVARIABLE / SETMINVARIABLE / SETVARIABLE / SETCOUNTVARIABLE).

PowerCenter stores the final value in the repository when the session succeeds and uses it as the
start value of the next run (unless the parameter file overrides it). Reproduce that with a control
table keyed by (workflow, session, variable):

    v = watermark.get(spark, "dw.ctl", "wf_sales_daily", "s_m_stage_orders", "LAST_EXTRACT_DT",
                      default=params["LAST_EXTRACT_DT"])
    ... df filtered with v ...
    watermark.set_if_succeeded(spark, "dw.ctl", ..., new_value=df.agg(F.max("order_dt")).first()[0],
                               aggregation="MAX")

Precedence (same as PowerCenter): value in parameter file > persisted value > initial value.
Pass ``prm_override`` when the .prm explicitly sets the variable for this run.
"""
from __future__ import annotations

from typing import Any

from pyspark.sql import SparkSession


def get(spark: SparkSession, ctl_schema: str, workflow: str, session: str, name: str,
        default: Any = None, prm_override: Any = None) -> Any:
    if prm_override not in (None, ""):
        return prm_override
    rows = spark.sql(
        f"SELECT value FROM {ctl_schema}.watermark WHERE workflow = :w AND session = :s AND name = :n",
        args={"w": workflow, "s": session, "n": name},
    ).collect()
    return rows[0][0] if rows else default


def set_if_succeeded(spark: SparkSession, ctl_schema: str, workflow: str, session: str, name: str,
                     new_value: Any, aggregation: str = "MAX", run_id: str = "") -> None:
    """Persist the variable. Call only after all targets of the session were written successfully.
    aggregation MAX/MIN keeps the larger/smaller of old and new (SETMAXVARIABLE/SETMINVARIABLE)."""
    if new_value is None:
        return
    value = str(new_value)
    agg = aggregation.upper()
    keep = {"MAX": "GREATEST(t.value, s.value)", "MIN": "LEAST(t.value, s.value)"}.get(agg, "s.value")
    spark.sql(
        f"""MERGE INTO {ctl_schema}.watermark t
            USING (SELECT :w AS workflow, :s AS session, :n AS name, :v AS value, :r AS run_id) s
            ON t.workflow = s.workflow AND t.session = s.session AND t.name = s.name
            WHEN MATCHED THEN UPDATE SET t.value = {keep}, t.run_id = s.run_id, t.updated_ts = current_timestamp()
            WHEN NOT MATCHED THEN INSERT (workflow, session, name, value, run_id, updated_ts)
                 VALUES (s.workflow, s.session, s.name, s.value, s.run_id, current_timestamp())""",
        args={"w": workflow, "s": session, "n": name, "v": value, "r": run_id},
    )
