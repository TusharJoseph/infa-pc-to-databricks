# Databricks notebook source
# =============================================================================================
# Session   : {{SESSION}}                Mapping : {{MAPPING}}
# Workflow  : {{WORKFLOW}}               Folder  : {{FOLDER}}
# Source XML: {{XML_FILE}}
# Spec      : specs/{{MAPPING}}.md
# Generated from templates/notebook_template.py — keep the cell structure.
# =============================================================================================

# COMMAND ----------
# 1. Parameters & audit
from pyspark.sql import functions as F, Window
from infa2dbx import params, expr, transforms, io_delta, audit, watermark

P = params.get_params(dbutils, {
    "catalog": "dw_dev",
    "run_id": "",
    # one entry per $$ parameter used by the mapping/session (defaults = resolved .prm values)
    # "LAST_EXTRACT_DT": "01/01/1900 00:00:00",
})
CAT = P["catalog"]
STG, INT, GOLD, CTL = f"{CAT}.stg", f"{CAT}.int", f"{CAT}.gold", f"{CAT}.ctl"
A = audit.start(spark, CTL, workflow="{{WORKFLOW}}", task="{{SESSION}}", run_id=P["run_id"])

# COMMAND ----------
# 2. Sources — one block per Source Qualifier
# INFA: SQ_<NAME> (Source Qualifier)
# SQ override translated with oracle-sql-to-spark; $$ params substituted via params.substitute
# df_sq_x = spark.sql(params.substitute("""SELECT ... FROM {STG}.schema__table WHERE ...""", P).format(STG=STG))
# A.source("SQ_<NAME>", df_sq_x.count())

# COMMAND ----------
# 3. Transformations — one block per instance, topological order from the inventory
# INFA: EXP_<NAME> (Expression)
# df_exp = df_sq_x.select(...)

# INFA: LKP_<NAME> (Lookup Procedure) — policy: <Use First Value|...>
# df_lkp_src = spark.table(f"{STG}.schema__lookup_table")
# df_x = transforms.lookup(df_exp, df_lkp_src, [("in_col", "=", "LKP_COL")], ["RET_COL"], policy="Use First Value")

# COMMAND ----------
# 4. Targets — in TARGETLOADORDER
# INFA: <TARGET> (Target Definition) — truncate=<YES|NO>, treat rows as=<Insert|Data driven>
# n = io_delta.write_table(expr.oracle_empty_as_null(df_final), f"{GOLD}.<table>", A.run_id, mode="overwrite")
# A.target("<TARGET>", n)

# COMMAND ----------
# 5. Persist mapping variables & close audit
# watermark.set_if_succeeded(spark, CTL, "{{WORKFLOW}}", "{{SESSION}}", "<VAR>", new_value, "MAX", A.run_id)
A.end(dbutils)
