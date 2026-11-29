# 01 — Target architecture

## Layers

| Layer | UC schema | Contents | Written by | Retention |
|---|---|---|---|---|
| Landing | `/Volumes/<catalog>/landing/files` | Flat files referenced by `$InputFile*` / source file params | Upstream drops / ingest tasks | 30 days |
| Staging (bronze) | `<catalog>.stg` | 1:1 copies of every Oracle **source** table and file source, plus `_ingest_ts`, `_run_id` | `ingest_*` tasks | Overwrite per run (full) or append+merge (CDC) |
| Intermediate (silver) | `<catalog>.int` | Only intermediates classified **INT_KEEP** (see doc 05); rejects tables; dedup/conformed entities reused by many mappings | Session notebooks | Per table, default overwrite |
| Gold | `<catalog>.gold` | Facts, dimensions, aggregates that Oracle reports consume | Session notebooks | System of record, Delta time travel 30 days |
| Control | `<catalog>.ctl` | `run_audit`, `watermark`, `param_values`, `recon_results` | Framework | Permanent |
| Oracle reporting | existing Oracle schemas | Same table names, DDL, grants as today | `publish_*` tasks | Unchanged |

## Run lifecycle (one Databricks Job run = one PowerCenter workflow run)

```
job params (from .prm)  ─►  init_run  ─►  ingest_* (parallel)  ─►  session tasks (DAG = workflow links)
                                                                        │
                                                                        ▼
                                                    recon_* (optional, gating)  ─►  publish_* (Oracle)  ─►  close_run
```

- `init_run` creates a `run_id`, writes resolved parameters to `ctl.param_values`, and sets task values (`run_id`, `business_date`).
- `ingest_*` tasks extract each Oracle source **once**. Use partitioned JDBC reads (`partitionColumn`, `lowerBound`, `upperBound`, `numPartitions`, `fetchsize=10000`) or incremental predicates from `ctl.watermark`. Where the workspace has Lakehouse Federation for Oracle or a CDC feed, ingest can read from those instead — the downstream contract (a Delta table in `stg`) stays the same.
- Session tasks mirror the PowerCenter workflow graph. Session-to-session handoffs through Oracle work tables are replaced by Delta `int` tables or eliminated (doc 05).
- `publish_*` tasks run only after all gold-producing tasks succeed (and recon passes, if gating), so Oracle reports never see a half-loaded warehouse.

## Why stage sources first

PowerCenter pushes rows through the Integration Service next to the database. A naive port that keeps reading Oracle inside every notebook (per lookup, per session) pays the network round-trip many times and is typically slower than the original. Extracting each source once, in parallel and partitioned, then doing every join/lookup in Spark, removes that latency from the critical path. For large, frequently changing sources, move ingest to CDC so `stg` is already current when the job starts.

## Compute

- Job clusters (or serverless jobs compute where allowed) per job; one shared job cluster across tasks of a job to avoid start-up per task.
- Ingest tasks: JDBC-bound — scale with `numPartitions` (respect Oracle-side session limits, agree a max with the DBA, default 8).
- Oracle JDBC driver (`ojdbc11`) installed as a cluster library from a UC Volume; `oracledb` (thin mode) Python package for control SQL in publish tasks.

## Security

- Oracle credentials in a Databricks secret scope (`oracle-<env>`), keys `user`, `password`, `url`.
- Service principal runs the job; UC grants: `USE CATALOG`, `USE SCHEMA`, `SELECT`/`MODIFY` on the three schemas.
- Oracle write-back user owns or has `INSERT`, `DELETE`, `ALTER` (for partition exchange) on the gold tables only.
