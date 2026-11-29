# 06 — Writing gold tables back to Oracle

Reports keep querying Oracle, so every `GOLD` table is overwritten in Oracle after the Delta gold table is built and (optionally) reconciled. Three strategies; choose per table in the bundle config (`publish_strategy`).

## Strategies

| Strategy | How | Reader impact during load | Use when |
|---|---|---|---|
| `truncate_insert` | Spark JDBC `mode("overwrite")` **with `truncate=true`** | Table is empty / partially loaded until the write finishes (TRUNCATE is DDL and auto-commits) | Small tables (< ~1M rows), or a load window when no reports run |
| `stage_swap` (default) | 1) truncate-insert into `<TABLE>_DBX_STG` (same DDL); 2) one transaction: `DELETE FROM <TABLE>; INSERT INTO <TABLE> SELECT … FROM <TABLE>_DBX_STG; COMMIT` | Readers see the old data until commit, then the new data — no empty window | Most tables up to tens of millions of rows |
| `partition_exchange` | 1) truncate-insert into `<TABLE>_DBX_STG`; 2) `ALTER TABLE <TABLE> EXCHANGE PARTITION <P_ALL> WITH TABLE <TABLE>_DBX_STG INCLUDING INDEXES WITHOUT VALIDATION` | Near-instant metadata swap | Very large tables; requires the target to be partitioned (a single list/range partition is enough) and the DBA's agreement |

**Never** use `mode("overwrite")` without `truncate=true`: Spark then drops and recreates the table with its own inferred DDL (e.g. `VARCHAR2(255)`, `NUMBER(38,10)`), destroying grants, indexes, constraints, comments, synonyms and statistics that reports depend on.

## Mechanics (implemented in `framework/src/infa2dbx/io_oracle.py`)

1. **Conform the DataFrame to the Oracle table:** read the Oracle column list (`ALL_TAB_COLUMNS`), drop technical columns, upper-case names, cast to Oracle-compatible types, order columns as in Oracle, fail if a required (NOT NULL, no default) Oracle column is missing.
2. **Empty-string → NULL** on all string columns (doc 04).
3. **Write** with `batchsize=10000`, `numPartitions` ≤ the agreed Oracle session limit (default 8), `isolationLevel=READ_COMMITTED`. Bulk loads: ask the DBA whether `NOLOGGING` on the stage table is acceptable.
4. **Swap** via python-oracledb (thin mode, no Oracle client needed) — runs on the driver, works on shared/standard access-mode clusters where py4j JVM access is blocked.
5. **Verify:** `SELECT COUNT(*)` in Oracle equals the Delta count; write the result to `ctl.run_audit`; raise on mismatch.
6. **Stats:** optionally `DBMS_STATS.GATHER_TABLE_STATS` after the swap (config flag), because report query plans were tuned against fresh stats from the PowerCenter load.

## One-time Oracle setup per gold table

```sql
-- stage table with identical structure, no indexes needed for stage_swap
CREATE TABLE DWH.F_SALES_DBX_STG AS SELECT * FROM DWH.F_SALES WHERE 1 = 0;

-- partition_exchange only: stage must also match indexes for INCLUDING INDEXES
-- and the target must be partitioned, e.g.
-- ALTER TABLE DWH.F_SALES MODIFY PARTITION BY LIST (LOAD_FLAG) (PARTITION P_ALL VALUES (DEFAULT)) ONLINE;
```

## Ordering and dependencies

- Publish tasks depend on **all** gold-producing tasks of the job (and recon gates if enabled), so reports never see a mix of new facts and old dimensions.
- Publish dimensions before facts if Oracle has enforced FKs from facts to dimensions; if FKs are enforced and `stage_swap` deletes parent rows, use `DISABLE`/`ENABLE NOVALIDATE` constraint steps (configurable `pre_sql` / `post_sql`) — agree with the DBA.
- During the parallel-run phase publish to the shadow schema (`oracle_publish_schema` bundle variable).
