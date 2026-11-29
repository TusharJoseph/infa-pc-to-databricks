# Databricks notebook source
# Generic publish task: <catalog>.gold.<table> → Oracle <schema>.<TABLE>, DDL preserved (docs/06).
from infa2dbx.io_oracle import OracleConn, publish_table

for w, d in [("catalog", ""), ("secret_scope", ""), ("gold_table", ""), ("oracle_schema", ""),
             ("oracle_table", ""), ("strategy", "stage_swap"), ("partition_name", ""),
             ("num_partitions", "8"), ("gather_stats", "false"), ("publish_enabled", "true")]:
    dbutils.widgets.text(w, d)
g = dbutils.widgets.get

if g("publish_enabled").lower() != "true":
    dbutils.notebook.exit("publish disabled")

df = spark.table(f'{g("catalog")}.gold.{g("gold_table")}')
res = publish_table(df, OracleConn.from_secrets(dbutils, g("secret_scope")),
                    f'{g("oracle_schema")}.{g("oracle_table")}', strategy=g("strategy"),
                    partition_name=g("partition_name") or None, num_partitions=int(g("num_partitions")),
                    gather_stats=g("gather_stats").lower() == "true")
dbutils.jobs.taskValues.set("rows", res["rows"])
print(res)
