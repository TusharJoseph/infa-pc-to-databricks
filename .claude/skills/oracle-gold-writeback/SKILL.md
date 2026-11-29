---
name: oracle-gold-writeback
description: Overwrite Oracle reporting tables from Databricks gold Delta tables without breaking reports — conform columns and types to the existing Oracle DDL, choose truncate_insert / stage_swap / partition_exchange, verify counts. Use when adding or troubleshooting publish tasks, or when the user asks how gold data gets back to Oracle.
---

# Publish gold tables to Oracle

Read `docs/06-oracle-writeback.md` for the strategy trade-offs.

## Per gold table
1. Confirm the table is `GOLD`/`GOLD_INT` in `table_classification.csv` and pick `publish_strategy`:
   - `< ~1M rows` and no daytime readers → `truncate_insert`
   - default → `stage_swap`
   - very large, DBA agrees, target partitioned → `partition_exchange` (set `partition_name`)
2. Ask the DBA to create `<TABLE>_DBX_STG` (`CREATE TABLE … AS SELECT * FROM <TABLE> WHERE 1=0`) and grant the publish user `INSERT, DELETE, SELECT` on both (plus `ALTER` for partition exchange).
3. Check the gold Delta schema against Oracle before the first run:
   ```python
   from infa2dbx.io_oracle import OracleConn, get_oracle_columns, conform_to_oracle
   conn = OracleConn.from_secrets(dbutils, "oracle-dwh-dev")
   cols = get_oracle_columns(conn, "DWH", "F_SALES")
   conform_to_oracle(spark.table("dw_dev.gold.f_sales"), cols).printSchema()   # raises on missing / extra / over-length
   ```
4. The generated `publish_<schema>__<table>` task (generic notebook `_framework/publish_oracle_table.py`) does the rest. Add `pre_sql`/`post_sql` (e.g. disable/enable FK constraints, refresh MVs) by copying the generic notebook only when needed.

## Rules
- Never `mode("overwrite")` without `truncate=true` (drops the Oracle table). Never let Spark create Oracle tables.
- Column names are upper-cased on publish; Delta technical columns (`_run_id`, `_load_ts`, `_dd_*`) are dropped.
- Strings: `''` → NULL; values longer than `CHAR_LENGTH` fail the publish (Informatica would have truncated or rejected — decide per column in the spec, and truncate in the notebook if that was the behaviour).
- `DATE` columns receive TIMESTAMP values; fractional seconds are dropped by Oracle `DATE`.
- `numPartitions` (default 8) = concurrent Oracle sessions; agree a ceiling with the DBA.
- Publish only after every gold-producing task succeeded (`run_if: NONE_FAILED`), and after recon gates during parallel run.
- During parallel run, `oracle_publish_schema` points to the shadow schema (`DWH_DBX`); switch to the live schema at cut-over only.

## Troubleshooting
| Symptom | Cause / fix |
|---|---|
| `ORA-00904: invalid identifier` | Column name case/quoting — publish conforms names; check for columns not in Oracle |
| `ORA-12899: value too large` | Over-length string — `conform_to_oracle` should have caught it; check multibyte chars vs `CHAR_LENGTH` semantics (BYTE vs CHAR) |
| `ORA-01400: cannot insert NULL` | NOT NULL Oracle column receives NULL (often from '' → NULL) — fix upstream |
| `ORA-02292` during stage_swap DELETE | FK children reference the table — publish children first with constraints disabled, or use partition exchange |
| Very slow publish | Increase `batchsize` (10k–50k), `numPartitions` within limits, ask for `NOLOGGING` on stage, drop stage indexes |
| Readers see empty table | Strategy is `truncate_insert` — switch to `stage_swap` |
