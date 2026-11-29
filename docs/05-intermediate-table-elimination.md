# 05 — Which Oracle tables survive, and where

PowerCenter workflows often use Oracle "work" tables to pass rows between sessions (`W_*`, `TMP_*`, `STG_*`, `*_WRK`). In Databricks many of these are unnecessary: the producing and consuming logic can share a DataFrame, or a Delta table is enough. Every Oracle table touched by in-scope workflows gets exactly one classification.

## Classes

| Class | Definition | Databricks treatment | Written back to Oracle? |
|---|---|---|---|
| `STG` | Read by in-scope sessions, written by none of them | `stg` Delta table via ingest task | No |
| `INT_ELIMINATE` | Written **and** read only by in-scope sessions, no outside consumer, and none of the keep rules apply | DataFrame / temp view inside the consuming notebook; producer and consumer logic merged | No |
| `INT_KEEP` | Written and read only by in-scope sessions, but at least one keep rule applies | `int` Delta table | No |
| `GOLD` | Written by in-scope sessions and read by **anything outside** them (reports, views, other ETL, users, extracts) | `gold` Delta table + `publish_*` task | **Yes — overwrite** |
| `GOLD_INT` | Written and read inside the scope **and** also read outside | `gold` + publish; downstream notebooks read the Delta copy | Yes |
| `EXTERNAL_TARGET` | Written by in-scope sessions but also written by an out-of-scope process | Flag; needs a design decision (usually keep publish but switch from overwrite to merge) | Case by case |

## Keep rules (any one ⇒ `INT_KEEP`)

1. **Fan-out:** read by ≥ 2 sessions in different notebooks/workflows.
2. **Schedule boundary:** producer and consumer run in different workflows or on different schedules.
3. **Restartability:** producer takes > 15 min and the consumer is likely to be re-run on failure.
4. **Audit/regulatory:** the table is used as evidence (snapshots, as-of extracts).
5. **Size/complexity:** the intermediate is large and the consumer joins it multiple ways — persisting avoids recomputing a wide lineage (prefer this over `cache()` across tasks, which is impossible anyway).
6. **Stateful:** the table accumulates across runs (history, SCD staging, "previous run" comparisons). Accumulating tables are never DataFrame-only.

## Evidence that a table has outside consumers

Run as a DBA or a user with the relevant `DBA_*` access, and record the output in `input/oracle_consumers/`:

```sql
-- 1. Database objects that depend on the table (views, procedures, MVs, synonyms)
SELECT owner, name, type, referenced_owner, referenced_name
FROM   dba_dependencies
WHERE  referenced_type = 'TABLE'
AND    referenced_owner = :schema AND referenced_name = :table_name;

-- 2. SQL executed against the table by users other than the ETL account (cursor cache + AWR)
SELECT DISTINCT s.parsing_schema_name, s.module, s.sql_id
FROM   dba_hist_sqltext t
JOIN   dba_hist_sqlstat s ON s.sql_id = t.sql_id
WHERE  UPPER(t.sql_text) LIKE '%' || :table_name || '%'
AND    s.parsing_schema_name NOT IN (:etl_user);

-- 3. Grants to other users/roles (a grant is a hint, not proof)
SELECT grantee, privilege FROM dba_tab_privs
WHERE  owner = :schema AND table_name = :table_name;
```

Also check: report-tool catalogues (OBIEE RPD, Tableau/Power BI data sources, Cognos packages), downstream extract jobs, and data-sharing agreements. AWR retention is limited — ask the DBA for retention and widen the window around month-end if possible.

## Merging producer and consumer when eliminating

- If session A writes `W_X` and session B only reads `W_X`, generate **one notebook** for A+B (`s_m_A__s_m_B.py`) or keep two notebooks with A writing a Delta `int` table — choose the single notebook only when A and B are adjacent in the DAG with no other dependents.
- Remove the corresponding pre-session `TRUNCATE` SQL, the target definition, and the source qualifier for `W_X` in B.
- Keep the Informatica instance names in comments so reviewers can trace the merge.
- Record the decision in the spec's *Intermediate tables* section and in `table_classification.csv` (`decision_reason`).

## Output file

`output/inventory/table_classification.csv`

| column | meaning |
|---|---|
| `oracle_table` | `SCHEMA.TABLE` |
| `written_by` / `read_by` | session lists from the inventory |
| `outside_consumers` | evidence summary (`view:V_SALES; awr:REPORT_USER`) or `none_found` |
| `class` | one of the classes above |
| `keep_rule` | 1–6 for `INT_KEEP` |
| `databricks_table` | target Delta name, or `dataframe:<notebook>` |
| `decision_reason`, `approved_by` | free text, sign-off |
