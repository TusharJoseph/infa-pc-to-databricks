---
name: workflow-to-databricks-job
description: Turn a PowerCenter workflow (sessions, worklets, decision/command/email tasks, link conditions, scheduler) into a Databricks Job defined as an Asset Bundle YAML resource with the same DAG order, ingest tasks for staging tables at the root and Oracle publish tasks for gold tables at the end. Use after the sessions' notebooks are planned, and whenever a workflow changes.
---

# Workflow → Databricks Job (Asset Bundle)

## Steps
1. Make sure `output/inventory/table_classification.csv` is final (skill `medallion-layering`), and parameters are parsed (`output/params`).
2. Generate:
   ```bash
   python .claude/skills/workflow-to-databricks-job/scripts/build_job.py output/inventory \
       --params output/params -o bundle/resources [--workflow wf_x] [--timezone Asia/Kolkata]
   ```
3. Work through `bundle/resources/<wf>.warnings.md` item by item. Typical edits:
   - **INT_ELIMINATE merges**: replace producer + consumer session tasks with one task pointing at the merged notebook; re-point their downstream/failed-path dependencies to it; delete decision tasks that became in-notebook guards.
   - **Command tasks**: shell scripts become notebooks or are dropped if they only notify/move files that no longer exist.
   - **Email tasks**: add `email_notifications` / `webhook_notifications` on the job (`on_failure`, `on_success`).
   - **Unconditional links**: confirm whether downstream should really run after an upstream failure.
4. Copy `templates/bundle/databricks.yml` and `templates/bundle/notebooks/_framework/` into `bundle/` once; then `databricks bundle validate -t dev` and `databricks bundle deploy -t dev`.
5. Open the job in the workspace and compare its graph with `output/inventory/workflows/<wf>.mmd`.

## Mapping rules (implemented by the script)
| PowerCenter | Databricks |
|---|---|
| Workflow | Job (`max_concurrent_runs: 1`, shared job cluster `etl`) |
| Workflow parameters (`$$` at workflow scope) | Job `parameters` |
| Session | Notebook task `notebooks/<folder>/<wf>/<session>.py`; session-scope parameter overrides in `base_parameters` |
| Start task | Replaced by `init_run` → `ingest_*` |
| Worklet | Flattened; inner task keys prefixed `<worklet>__` |
| Link, no condition | `depends_on` (ALL_SUCCESS by default; `--unconditional-links all_done` for strict PowerCenter semantics, where the downstream runs even if upstream failed) |
| `$t.Status = SUCCEEDED` / `FAILED` | `run_if: ALL_SUCCESS` / `AT_LEAST_ONE_FAILED` |
| Decision task | `condition_task`; links `$dec.Condition = TRUE/FALSE` → `depends_on.outcome: "true"/"false"` |
| `$t.TgtSuccessRows > 0`, `$t.SrcSuccessRows`, `$t.TgtFailedRows` | synthetic `condition_task` on task values set by `audit.end()` |
| `$$VAR` in a link/decision | `condition_task` on `{{job.parameters.VAR}}` |
| `TREAT_INPUTLINK_AS_AND = NO` (OR join) | `run_if: AT_LEAST_ONE_SUCCESS` |
| Assignment task | Notebook setting task values |
| Command task | Notebook (TODO) |
| Email task | Job notifications |
| Timer / Event Wait (file) | Job schedule / file-arrival trigger |
| Scheduler (daily at hh:mm) | `schedule.quartz_cron_expression`, generated **PAUSED** |
| Gold table writers | `publish_*` task per gold table, `run_if: NONE_FAILED` |

## Limits to know
- Databricks applies one `run_if` to all of a task's dependencies. A PowerCenter task with mixed incoming conditions (one SUCCEEDED link, one FAILED link) must be split into two tasks or redesigned — the script warns.
- Link conditions with AND/OR/functions are not auto-translated: write a small notebook that evaluates them and sets a task value, then a `condition_task` on it.
- Workflow variables changed by Assignment tasks and read by later links → task values (`dbutils.jobs.taskValues.set/get`).
- *Suspend on error* has no equivalent; use *Repair run* to rerun failed tasks — notebooks must be idempotent (overwrite / MERGE, never blind append).
