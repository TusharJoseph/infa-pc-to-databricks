# Databricks notebook source
# Generic ingest task: one Oracle source table → <catalog>.stg.<schema>__<table> (overwrite).
from infa2dbx.io_oracle import OracleConn, ingest_to_stg

for w, d in [("catalog", ""), ("secret_scope", ""), ("oracle_table", ""), ("stg_table", ""),
             ("predicate", ""), ("partition_column", ""), ("lower_bound", ""), ("upper_bound", ""),
             ("num_partitions", "8"), ("custom_schema", ""), ("run_id", "")]:
    dbutils.widgets.text(w, d)
g = dbutils.widgets.get

conn = OracleConn.from_secrets(dbutils, g("secret_scope"))
kwargs = {}
if g("partition_column"):
    kwargs.update(partition_column=g("partition_column"), lower_bound=g("lower_bound"),
                  upper_bound=g("upper_bound"), num_partitions=int(g("num_partitions")))
if g("custom_schema"):
    kwargs["custom_schema"] = g("custom_schema")

n = ingest_to_stg(spark, conn, g("oracle_table"), f'{g("catalog")}.stg.{g("stg_table")}', g("run_id"),
                  predicate=g("predicate") or None, **kwargs)
dbutils.jobs.taskValues.set("rows", n)
print(f'{g("oracle_table")} -> stg.{g("stg_table")}: {n} rows')
