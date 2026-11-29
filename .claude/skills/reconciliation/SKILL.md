---
name: reconciliation
description: Prove that a migrated Databricks pipeline produces the same results as the legacy Informatica PowerCenter load — row counts, key differences, column aggregates and row-hash comparison between the Oracle table loaded by PowerCenter and the Databricks gold table (or its shadow-schema publish). Use after converting a session, during parallel runs, and before cut-over.
---

# Reconcile legacy vs migrated output

Levels and pass criteria: `docs/07-validation-and-cutover.md`.

## Steps
1. For each target, add `recon/<workflow>.yml`:
   ```yaml
   targets:
     - name: F_SALES
       legacy: {oracle_table: DWH.F_SALES}              # loaded by PowerCenter
       new:    {delta_table: gold.f_sales}              # or {oracle_table: DWH_DBX.F_SALES} for the shadow publish
       keys: [SALES_DT, REGION]
       numeric_cols: [TOTAL_AMOUNT, ORDER_CNT]
       tolerance: 0
       filter: "SALES_DT >= DATE '2026-11-01'"          # optional: same business-date window on both sides
   ```
2. Run in a notebook (or as a `recon_*` job task before publish during parallel run):
   ```python
   from infa2dbx.io_oracle import OracleConn, read_table
   from infa2dbx.recon import compare
   legacy = read_table(spark, OracleConn.from_secrets(dbutils, "oracle-dwh-dev"),
                       query="SELECT * FROM DWH.F_SALES WHERE SALES_DT >= DATE '2026-11-01'")
   new = spark.table("dw_dev.gold.f_sales").where("sales_dt >= '2026-11-01'")
   for c in compare(legacy, new, keys=["SALES_DT", "REGION"], numeric_cols=["TOTAL_AMOUNT", "ORDER_CNT"]):
       print(c)
   ```
   Persist results to `ctl.recon_results` for the parallel-run report.
3. For every failed check, sample the differing keys (`detail`), trace them through the spec, and classify: **migration defect** (fix), **legacy defect** (document, get business sign-off), or **timing** (source snapshot differs — rerun with aligned cut-off).
4. A session is done when L1–L4 pass for ≥ 5 consecutive business dates including a month-end.

## Common root causes of differences
| Difference | Likely cause |
|---|---|
| Few rows extra/missing | Lookup multiple-match policy; Router treated as exclusive; NULL handling in filter; `''` vs NULL; trailing spaces in CHAR keys |
| Sums differ in last decimals | High-precision off in Informatica (double) vs DECIMAL in Spark, or rounding of intermediates that used to round-trip through Oracle NUMBER(p,s) |
| Dates off by hours | Session time zone (Spark UTC vs Oracle DB time zone); `SYSDATE` usage |
| Non-aggregated aggregator columns differ | Last-row semantics with non-deterministic order |
| Surrogate keys differ | Expected — reconcile on business keys; check FK consistency instead |
| Whole table differs | Wrong source snapshot / watermark; parameter resolved from wrong .prm scope |
