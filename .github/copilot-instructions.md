# Copilot instructions

This repo converts Informatica PowerCenter mappings/workflows (Oracle) into Databricks PySpark notebooks + Databricks Jobs, with gold tables written back to Oracle. Full rules: `CLAUDE.md`. Procedures: `.claude/skills/*/SKILL.md`.

Key rules when suggesting code:
- Notebooks read only Delta tables in `${catalog}.stg|int|gold`; Oracle is read by ingest tasks and written by publish tasks only.
- Import helpers from `infa2dbx` (`params`, `expr`, `io_delta`, `io_oracle`, `audit`, `watermark`); don't inline copies.
- Use `expr.infa_substr`, `expr.iif`, `expr.decode`, `expr.infa_to_date`, `expr.oracle_empty_as_null` for Informatica semantics.
- Router → one filtered DataFrame per group (non-exclusive) + DEFAULT; Lookup → dedupe with `row_number()` per multiple-match policy, then left join; Update Strategy → Delta `MERGE`.
- Oracle write-back only through `io_oracle.publish_table()`; never JDBC `mode("overwrite")` without `truncate=true`.
- Secrets via `dbutils.secrets.get`; never literal credentials.
- Prefix each transformation block with `# INFA: <instance name> (<type>)`.
