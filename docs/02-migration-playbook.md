# 02 — Migration playbook

## Phase 0 — Collect inputs

| Item | How to get it | Where to put it |
|---|---|---|
| Repository XML | Repository Manager → *Export Objects* per workflow (include dependencies), or `pmrep objectexport -n <wf> -o workflow -f <folder> -m -s -b -r -u <file>.xml` | `input/xml/<folder>/` |
| Parameter files | From the Integration Service host (`$PMRootDir/BWParam/...` or as referenced by workflow/session *Parameter Filename*) | `input/prm/` |
| Oracle DDL | `DBMS_METADATA.GET_DDL` for every source/target table, plus indexes, grants, synonyms | `input/oracle_ddl/` |
| Oracle consumers | Views, procs, report tool catalogue, `V$SQL`/AWR evidence of who reads each target (doc 05) | `input/oracle_consumers/` |
| Run history | Last 30 runs: start/end per session, rows read/written (`REP_SESS_LOG`, `REP_WFLOW_RUN` MX views) | `input/run_history/` |
| Schedules | Scheduler config or enterprise scheduler (Control-M/Autosys) definitions | `input/schedules/` |

## Phase 1 — Assess (skills 1–3)

1. `infa-inventory` on all XML → inventory, complexity scores, table usage matrix.
2. `infa-parameter-files` → resolved parameter sets per workflow/session.
3. `medallion-layering` → `table_classification.csv`. Review with the data owner; this decides what gets written back to Oracle.
4. Produce wave plan: group workflows by shared gold tables; start with a low-complexity workflow that touches a representative set of transformation types.

## Phase 2 — Build foundation (once)

- Deploy `framework/` as a wheel; create `ctl` tables (`framework/sql/ctl_ddl.sql`).
- Create secret scopes, UC catalog/schemas, Volume for landing files and the Oracle JDBC driver.
- Configure the bundle (`templates/bundle/databricks.yml`) with `dev`, `test`, `prod` targets.

## Phase 3 — Convert per workflow (skills 4–7)

For each session in topological order: spec → notebook → job task → recon config. Generate ingest tasks for all `STG` tables first, then session tasks, then publish tasks. Pair-review every spec against the Informatica Designer view before generating code.

## Phase 4 — Validate (skill 9)

- **Parallel run:** run legacy PowerCenter and the Databricks job for the same business dates (≥ 5 cycles, incl. month-end). Databricks publishes into a *shadow* Oracle schema (`<schema>_DBX`) during this phase, not the live tables.
- Reconcile shadow vs live: counts, key diff, aggregates, hash diff. Track defects per mapping.

## Phase 5 — Cut over

1. Freeze PowerCenter changes. 2. Final parallel run passes. 3. Repoint publish tasks from shadow to live schema (bundle variable). 4. Disable PowerCenter schedule; enable Databricks schedule. 5. Keep PowerCenter workflows exportable but unscheduled for one full month-end cycle as rollback.

## Estimation guide (per session, after foundation)

| Complexity (from inventory) | Typical effort |
|---|---|
| Low (score < 15: SQ + EXP + target) | 0.5 day |
| Medium (15–40: lookups, joiners, aggregators) | 1–2 days |
| High (> 40: routers, update strategy, mapplets, unconnected lookups, SP transformations) | 3–5 days |

Add 30% for reconciliation and defect fixing.
