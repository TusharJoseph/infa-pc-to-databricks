"""Run / task audit rows (replaces PowerCenter session & workflow run statistics).

Downstream link conditions such as ``$s_x.TgtSuccessRows > 0`` read the task values set here:
``{{tasks.s_x.values.tgt_success_rows}}``.
"""
from __future__ import annotations

import json
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import SparkSession


@dataclass
class TaskAudit:
    spark: SparkSession
    ctl_schema: str            # e.g. "dw.ctl"
    workflow: str
    task: str
    run_id: str
    started: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    src_rows: dict[str, int] = field(default_factory=dict)
    tgt_rows: dict[str, int] = field(default_factory=dict)
    rejected_rows: int = 0

    def source(self, name: str, rows: int) -> None:
        self.src_rows[name] = rows

    def target(self, name: str, rows: int) -> None:
        self.tgt_rows[name] = rows

    def end(self, dbutils: Any | None = None, status: str = "SUCCEEDED", message: str = "") -> None:
        ended = datetime.now(timezone.utc)
        row = [(self.run_id, self.workflow, self.task, status, self.started, ended,
                json.dumps(self.src_rows), json.dumps(self.tgt_rows),
                sum(self.src_rows.values()), sum(self.tgt_rows.values()), self.rejected_rows, message)]
        cols = ["run_id", "workflow", "task", "status", "start_ts", "end_ts", "src_rows_json", "tgt_rows_json",
                "src_success_rows", "tgt_success_rows", "rejected_rows", "message"]
        self.spark.createDataFrame(row, cols).write.mode("append").saveAsTable(f"{self.ctl_schema}.run_audit")
        if dbutils is not None:
            tv = dbutils.jobs.taskValues
            tv.set("src_success_rows", sum(self.src_rows.values()))
            tv.set("tgt_success_rows", sum(self.tgt_rows.values()))
            tv.set("rejected_rows", self.rejected_rows)
            tv.set("status", status)


def start(spark: SparkSession, ctl_schema: str, workflow: str, task: str, run_id: str | None) -> TaskAudit:
    return TaskAudit(spark, ctl_schema, workflow, task, run_id or str(uuid.uuid4()))
