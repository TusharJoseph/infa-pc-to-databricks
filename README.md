# infa-pc-to-databricks

An agent-ready accelerator for migrating **Informatica PowerCenter** ETL (repository XML exports + `.prm` parameter files) running against **Oracle** into **Databricks PySpark notebooks orchestrated as a Databricks Job DAG**, with the final **gold tables overwritten back into Oracle** so existing reports keep working unchanged.

```
 Oracle (source schemas)                 Databricks (Unity Catalog)                         Oracle (reporting)
 ───────────────────────     ┌──────────────────────────────────────────────────────┐     ──────────────────
  SRC tables  ──JDBC/CDC──►  │ stg  (bronze)  raw 1:1 copies of Oracle/file sources │
  flat files  ──Volumes───►  │   │                                                  │
                             │   ▼  PySpark notebooks (1 per PowerCenter session)   │
                             │ int  (silver)  ONLY intermediates that earn a table  │
                             │   │            (others become DataFrames/temp views) │
                             │   ▼                                                  │
                             │ gold           warehouse facts/dims (Delta = system  │
                             │                of record)                           ─┼──JDBC──► GOLD tables
                             └──────────────────────────────────────────────────────┘  overwrite  (same DDL,
                                   Databricks Job = PowerCenter workflow DAG             grants, indexes)
```

## What's in the repo

| Path | Purpose |
|---|---|
| `CLAUDE.md` / `AGENTS.md` | Operating instructions for any coding agent (Claude Code, Copilot, Cursor…) working in this repo. **Read first.** |
| `.github/copilot-instructions.md` | Same rules, condensed, for GitHub Copilot. |
| `.claude/skills/` | Nine skills, one per migration step. Each has a `SKILL.md`; several include runnable scripts. |
| `docs/` | Architecture, playbook, conventions, type mapping, intermediate-table elimination, Oracle write-back, validation & cut-over. |
| `framework/` | `infa2dbx` Python package the generated notebooks import: parameters, Oracle/Delta I/O, Informatica-function shims, audit, watermarks. |
| `templates/` | Notebook template, mapping spec template, Databricks Asset Bundle (`databricks.yml`) + job template. |
| `samples/` | A small PowerCenter XML export, `.prm` file and Oracle-consumer evidence file to exercise the tooling. |
| `examples/` | Worked conversion of the sample: spec + notebook where the Oracle work table `W_ORDER_ENRICHED` is eliminated and two sessions merge into one notebook. |
| `tests/` | Unit tests for the parsers and the PySpark shims. |

## Skills (run in this order)

| # | Skill | Input → Output |
|---|---|---|
| 1 | `infa-inventory` | PowerCenter XML → `output/inventory/*.json|csv`, complexity score, table usage |
| 2 | `infa-parameter-files` | `.prm` → resolved parameters per workflow/session, Databricks job/widget params |
| 3 | `medallion-layering` | Table usage + Oracle consumer evidence → `table_classification.csv` (stg / int-keep / int-eliminate / gold) |
| 4 | `infa-mapping-to-pyspark` | One mapping + session → mapping spec → PySpark notebook |
| 5 | `infa-expression-language` | Informatica expressions → PySpark Column expressions (reference skill) |
| 6 | `oracle-sql-to-spark` | SQ overrides, lookup overrides, pre/post SQL, PL/SQL → Spark SQL (reference skill) |
| 7 | `workflow-to-databricks-job` | Workflow/worklet links → Databricks Job YAML (Asset Bundle) with the same DAG |
| 8 | `oracle-gold-writeback` | Gold Delta tables → Oracle overwrite (truncate-insert / stage-swap / partition-exchange) |
| 9 | `reconciliation` | Legacy Oracle output vs new pipeline → row/aggregate/hash diff report |

## Quick start

```bash
pip install -r requirements.txt

# 1. Inventory a repository export (folder, workflow or full repo export)
python .claude/skills/infa-inventory/scripts/parse_powercenter.py samples/wf_sales_daily.xml -o output/inventory

# 2. Resolve parameters
python .claude/skills/infa-parameter-files/scripts/parse_prm.py samples/wf_sales_daily.prm -o output/params

# 3. Classify tables (stg / int keep / eliminate / gold) using evidence of Oracle consumers
python .claude/skills/medallion-layering/scripts/classify_tables.py output/inventory --consumers samples/oracle_consumers.csv

# 4. Generate the job DAG (Databricks Asset Bundle resource) + review list
python .claude/skills/workflow-to-databricks-job/scripts/build_job.py output/inventory --params output/params -o output/bundle/resources

# 5. Ask the agent to convert each mapping:
#    "Convert mapping m_load_sales_fact using the infa-mapping-to-pyspark skill"
```

Run the tests with `pytest` (needs Java for the PySpark tests). Then deploy with the Databricks CLI: `databricks bundle validate && databricks bundle deploy -t dev`.

## Design principles

1. **Move compute to the data once.** Extract Oracle sources into `stg` Delta tables at the start of a run (or continuously via CDC). Every transformation then runs inside Databricks — no row-by-row JDBC lookups against Oracle.
2. **One PowerCenter session → one notebook task; one workflow → one job.** Keeps lineage traceable for audit and reconciliation.
3. **Delta is the system of record; Oracle is a published copy.** Gold is built and validated in Delta, then written to Oracle as the last step of the DAG.
4. **Intermediate tables must earn their place.** Oracle work tables that only exist to hand rows between Informatica sessions become DataFrames or temp views unless a documented rule says to keep them (`docs/05-intermediate-table-elimination.md`).
5. **Behavioural parity before optimisation.** Reproduce Informatica semantics (NULL handling, empty-string-is-NULL in Oracle, lookup multiple-match policy, Router non-exclusivity, Aggregator last-row behaviour) first; prove parity with `reconciliation`; then optimise.
