# Agent instructions — Informatica PowerCenter → Databricks migration

You are migrating Informatica PowerCenter ETL (XML exports + `.prm` files, Oracle sources/targets) into Databricks PySpark notebooks orchestrated by a Databricks Job, with gold tables written back to Oracle. Follow these rules in every task in this repo.

## 1. Target architecture (non-negotiable)

- **Unity Catalog, three schemas per domain:** `<catalog>.stg` (raw copies of sources), `<catalog>.int` (kept intermediates only), `<catalog>.gold` (warehouse tables). Catalog comes from bundle variable `catalog`; never hard-code it.
- **One PowerCenter session = one notebook** in `notebooks/<folder>/<workflow>/<session>.py` (Databricks source format). One workflow = one job in `bundle/resources/<workflow>.job.yml`. Worklets are flattened into the parent job unless reused by ≥2 workflows (then `run_job_task`).
- **Sources:** Oracle tables are read into `stg` **once per run** by dedicated ingest tasks (`ingest_<schema>_<table>`) at the root of the DAG, or kept current by CDC. Transformation notebooks read `stg`/`int`/`gold` Delta tables — **never Oracle directly**. Flat files land in a UC Volume.
- **Gold write-back** to Oracle happens in a final `publish_<table>` task per gold table, using `infa2dbx.io_oracle.publish_table()`. Never use Spark JDBC `mode("overwrite")` without `truncate=true` — it drops and recreates the Oracle table, losing grants, indexes, constraints and synonyms.
- All notebooks import the shared package `infa2dbx` (in `framework/`). Do not copy helper code into notebooks.

## 2. Workflow for any conversion task

1. Run / read the inventory (`output/inventory/`) — skill `infa-inventory`. Never convert from memory of what a mapping "probably" does.
2. Resolve parameters for the session — skill `infa-parameter-files`.
3. Check `output/inventory/table_classification.csv` (skill `medallion-layering`) to know which Oracle tables become `stg`, `int`, DataFrame-only, or `gold`.
4. Write the **mapping spec** first (`templates/mapping_spec_template.md` → `specs/<mapping>.md`): ports, transformations in topological order, expressions translated, open questions. Then generate the notebook from the spec — skill `infa-mapping-to-pyspark`.
5. Add/update the job task(s) — skill `workflow-to-databricks-job`.
6. Add reconciliation checks — skill `reconciliation`.

## 3. Semantic-parity rules (most common sources of wrong results)

- **Empty string vs NULL:** Oracle stores `''` as NULL. Informatica writing to Oracle therefore never produced empty strings. Apply `infa2dbx.expr.oracle_empty_as_null()` to string outputs of any notebook replacing an Oracle-target session.
- **Trailing spaces:** Informatica on Oracle often compares `CHAR` columns with padding. Trim deliberately, and document it in the spec, when reading `CHAR(n)` columns.
- **SUBSTR is 1-based**; Informatica treats start `0` as `1`; negative start counts from the end. Use `expr.infa_substr`, not `F.substring`, unless the start is a literal ≥ 1.
- **Router groups are not exclusive.** A row goes to *every* group whose condition is true; DEFAULT gets rows matching none. Do not translate a Router to `when/otherwise`.
- **Lookup multiple-match policy** (`Use First Value | Use Last Value | Use Any Value | Report Error | Return All`): First/Last depend on the lookup's ORDER BY (default: all lookup ports in port order). Deduplicate the lookup DataFrame with an explicit `row_number()` before joining; never rely on join order.
- **Lookup with no match returns NULL** for return ports (unless a default is defined) → always `left` join.
- **Joiner types are named from the master's point of view:** `Normal` = inner; `Master Outer` = keep all **detail** rows (left join detail→master); `Detail Outer` = keep all **master** rows; `Full Outer` = full.
- **Aggregator non-aggregated, non-group-by ports return the value from the last row** of the group in input order. Reproduce with `F.last(col, ignorenulls=False)` over an explicit ordering, or raise it as an open question if input order isn't deterministic.
- **Update Strategy** (`DD_INSERT=0, DD_UPDATE=1, DD_DELETE=2, DD_REJECT=3`) + session "Treat source rows as" → Delta `MERGE`. Rejected rows go to `<catalog>.int.<target>_rejects`, never silently dropped.
- **Sequence Generator** → Delta `GENERATED ALWAYS AS IDENTITY` for new surrogate keys, or `max(key) + row_number()` when keys are written back to Oracle and must stay contiguous with existing values. Note the choice in the spec.
- **Persistent mapping variables** (`SETMAXVARIABLE`, `SETVARIABLE` with "persistent" flag) → `infa2dbx.watermark` control table. Never use notebook state.
- **Date formats:** Informatica default is `MM/DD/YYYY HH24:MI:SS`. Convert format strings with `expr.infa_to_spark_datefmt()`; never hand-translate.
- **Decimal precision:** Oracle `NUMBER` without precision maps to `DECIMAL(38,10)` by default in Spark — explicitly cast to the precision documented in `docs/04-type-mapping.md`.

## 4. Coding standards

- PySpark DataFrame API first; Spark SQL allowed for large SQ overrides translated 1:1 (keeps review diff small).
- Name DataFrames after the Informatica instance they replace: `df_sq_orders`, `df_exp_derive`, `df_lkp_customer`. Put the Informatica instance name in a comment above each block: `# INFA: EXP_DERIVE_COLUMNS (Expression)`.
- Every notebook: widgets from `infa2dbx.params`, `audit.start()/end()` calls, row counts logged for each source and target, `spark.sql.ansi.enabled` left at the workspace default but casts made explicit.
- No `collect()` / `toPandas()` on data-sized DataFrames. No Python UDFs where a built-in function exists.
- Broadcast lookups under ~200 MB (`F.broadcast`); never re-read a lookup table inside a loop.
- Secrets only via `dbutils.secrets.get(scope, key)`. Never write credentials, hostnames or schema passwords into notebooks, YAML or specs.

## 5. What to flag instead of guessing

Stop and add an entry to the spec's **Open questions** section (and the PR description) when you meet: Stored Procedure / Java / Custom / External Procedure transformations, `ERROR()`/`ABORT()` semantics, unconnected lookups called conditionally with side-effects, session-level commit intervals that the business depends on, `Treat source rows as = Data driven` without an Update Strategy, pre/post-session SQL that alters Oracle objects, or any target also written by a system outside the migration scope.

## 6. Definition of done for a converted session

- Spec in `specs/`, notebook in `notebooks/`, task in the job YAML, reconciliation config in `recon/`.
- `pytest` passes; `databricks bundle validate` passes.
- Reconciliation against the legacy Oracle output: row counts equal, key-level diff empty, numeric column sums equal to the documented tolerance.
