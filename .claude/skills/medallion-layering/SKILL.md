---
name: medallion-layering
description: Decide for every Oracle table used by the PowerCenter workflows whether it becomes a Databricks staging table, a kept intermediate (int), a DataFrame only (eliminated), or a gold table written back to Oracle. Use after the inventory and before converting mappings or generating jobs.
---

# Classify tables into stg / int / DataFrame / gold

Read `docs/05-intermediate-table-elimination.md` first — it defines the classes and keep rules.

## Steps
1. Gather evidence of **outside consumers** for every table that in-scope sessions write (`table_usage.csv`, role `write`). Use the SQL in doc 05 (`DBA_DEPENDENCIES`, AWR SQL text, grants) plus report catalogues. Record it as `input/oracle_consumers/consumers.csv`:
   ```csv
   oracle_table,consumer,evidence
   DWH.F_SALES,V_SALES_DASHBOARD,dependency
   DWH.F_SALES,REPORT_USER,awr
   ```
2. Optional: session durations from run history (`session,avg_minutes`) to apply keep rule 3, and a list of out-of-scope writers (`oracle_table,writer`).
3. Run:
   ```bash
   python .claude/skills/medallion-layering/scripts/classify_tables.py output/inventory \
       --consumers input/oracle_consumers/consumers.csv \
       --run-history input/run_history/sessions.csv --catalog dw \
       -o output/inventory/table_classification.csv
   ```
4. Review every row with the data owner. Set `approved_by` — approved rows are never overwritten by re-runs. Adjust `publish_strategy` (`truncate_insert` / `stage_swap` / `partition_exchange`, doc 06) per gold table.
5. Commit `table_classification.csv` (copy it to `config/` — `output/` is git-ignored).

## Applying the classification
| Class | Notebook impact | Job impact |
|---|---|---|
| `STG` | Read `spark.table(f"{STG}.<schema>__<table>")` | One `ingest_*` task |
| `INT_ELIMINATE` | Producer and consumer logic in one notebook; the table becomes a DataFrame. Reproduce the Oracle round-trip: cast to the Oracle column types, `oracle_empty_as_null`. | Producer/consumer tasks merged; decision tasks between them become in-notebook guards |
| `INT_KEEP` | Write/read `int.<table>` | Normal dependency |
| `GOLD` / `GOLD_INT` | Write `gold.<table>`; downstream notebooks read the Delta copy | One `publish_*` task |
| `EXTERNAL_TARGET` | Write `gold.<table>` | Publish with MERGE semantics instead of overwrite — design with the owner of the other writer |

## Watch-outs
- A table that is truncated and reloaded but **also** read by a report in the morning is `GOLD_INT`, not intermediate — the AWR check matters.
- Tables written in append mode (no truncate) accumulate history → never eliminated (rule 6).
- Reject/error tables (from Router DEFAULT groups, `ERR_*`): usually `INT_KEEP` (in `int`) unless operations staff query them in Oracle.
- Lookup-only tables that are also written by the same workflow earlier (e.g. a dimension loaded then looked up) are `GOLD_INT`: later notebooks read the Delta gold copy, never Oracle.
