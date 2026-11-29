# 07 — Validation and cut-over

## Reconciliation levels (skill `reconciliation`)

| Level | Check | Pass criterion |
|---|---|---|
| L1 | Row count per target | Equal |
| L2 | Key set diff (anti-joins both directions on business key) | Both empty |
| L3 | Aggregates per numeric column (`SUM`, `MIN`, `MAX`, `COUNT DISTINCT`) overall and by 1–2 grouping columns (e.g. date, region) | Within tolerance (default 0; `0.01` for floating money) |
| L4 | Row hash diff (`sha2` of normalised concatenated columns, keyed) | Mismatches = 0, or each mismatch explained |

Normalisation for hashing: `rtrim` strings, empty → NULL, timestamps to second precision, decimals to the Oracle scale, NULL → `'~'`.

## Parallel run checklist

- [ ] Same source snapshot for both runs (run Databricks ingest at the same cut-off time as PowerCenter, or reconcile against PowerCenter outputs of the same business date).
- [ ] Databricks publishes to shadow schema.
- [ ] ≥ 5 consecutive daily cycles + one month-end pass L1–L4.
- [ ] Runtime per workflow ≤ PowerCenter runtime, or the gap is accepted.
- [ ] Failure / restart tested: kill a mid-DAG task, use *Repair run*, verify idempotent result.
- [ ] Alerts configured (job email/webhook notifications replacing PowerCenter Email tasks).

## Cut-over runbook

1. Change freeze on PowerCenter folder(s).
2. Last PowerCenter run completes; Databricks run for the same date reconciles clean.
3. Bundle deploy `prod` with `oracle_publish_schema` = live schema.
4. Unschedule PowerCenter workflow; enable job schedule/trigger.
5. Monitor first 3 runs; compare report outputs with business users.
6. Rollback: re-enable PowerCenter schedule; Databricks publish disabled via job parameter `PUBLISH_ENABLED=false`.
