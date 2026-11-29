# Databricks notebook source
# Generic first task of every migrated workflow job: creates run_id, records parameters.
import json, uuid
from datetime import datetime, timezone

dbutils.widgets.text("catalog", "")
dbutils.widgets.text("workflow", "")
dbutils.widgets.text("params_json", "{}")   # resolved .prm values for the workflow scope
cat, wf = dbutils.widgets.get("catalog"), dbutils.widgets.get("workflow")
params = json.loads(dbutils.widgets.get("params_json") or "{}")

run_id = f"{wf}-{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{uuid.uuid4().hex[:6]}"
rows = [(run_id, wf, "workflow", k, str(v)) for k, v in params.items()]
if rows:
    (spark.createDataFrame(rows, "run_id string, workflow string, scope string, name string, value string")
         .selectExpr("*", "current_timestamp() AS captured_ts")
         .write.mode("append").saveAsTable(f"{cat}.ctl.param_values"))
dbutils.jobs.taskValues.set("run_id", run_id)
print(run_id)
