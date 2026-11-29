# 03 — Naming and conventions

## Objects

| Informatica | Databricks | Example |
|---|---|---|
| Folder | Bundle sub-folder | `notebooks/SALES_DW/` |
| Workflow `wf_X` | Job `wf_X` (`bundle/resources/wf_X.job.yml`) | `wf_sales_daily` |
| Worklet `wklt_Y` | Tasks prefixed `wklt_Y__` (flattened) or a separate job | `wklt_dims__s_m_load_dim_customer` |
| Session `s_m_Z` | Notebook task `s_m_Z` → `notebooks/<folder>/<wf>/s_m_Z.py` | `s_m_load_sales_fact` |
| Mapping `m_Z` | Spec `specs/m_Z.md` | `specs/m_load_sales_fact.md` |
| Mapplet `mplt_W` | Python function in `notebooks/<folder>/_shared/mplt_W.py`, `%run` or import | `mplt_standardize_address` |
| Oracle source `SCH.TBL` | `<catalog>.stg.sch__tbl` (lower-case, double underscore) | `dw.stg.src_ord__orders` |
| Oracle intermediate kept | `<catalog>.int.<tbl>` | `dw.int.w_order_enriched` |
| Oracle gold target `SCH.TBL` | `<catalog>.gold.<tbl>`; published back to `SCH.TBL` | `dw.gold.f_sales` → `DWH.F_SALES` |
| Session param `$$LOAD_DATE` | Job parameter / widget `LOAD_DATE` | `{{job.parameters.LOAD_DATE}}` |
| Connection param `$DBConnection_Src` | Bundle variable / secret scope name | `oracle_src_scope` |

## Columns

- Delta column names are **lower_snake_case** in Databricks; `io_oracle.publish_table()` upper-cases them on write so they match Oracle unquoted identifiers. (Spark's Oracle dialect quotes identifiers, so a lower-case name would not match an Oracle column.)
- Technical columns on every `stg`/`int`/`gold` table: `_run_id STRING`, `_load_ts TIMESTAMP`. They are dropped by `publish_table()` unless the Oracle table has them.

## Notebook layout

```
# Databricks notebook source
# header: mapping, session, workflow, source XML file, spec link
# COMMAND ----------  1. parameters & audit start
# COMMAND ----------  2. sources (one cell per SQ)
# COMMAND ----------  3. transformations (one cell per INFA instance, in topological order)
# COMMAND ----------  4. targets (in target load order)
# COMMAND ----------  5. audit end, task values
```

## Git

- Branch per workflow: `wf/<workflow_name>`. PR must include spec, notebook, job YAML diff and the recon result summary.
- Generated inventory/output folders are not committed (`output/` is git-ignored); specs are.
