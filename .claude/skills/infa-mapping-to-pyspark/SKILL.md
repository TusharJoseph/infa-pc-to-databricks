---
name: infa-mapping-to-pyspark
description: Convert one Informatica PowerCenter mapping + session into a mapping spec and a Databricks PySpark notebook that reads stg/int/gold Delta tables, reproduces Informatica semantics, and writes Delta targets. Use for every mapping/session conversion request.
---

# Convert a mapping + session to a PySpark notebook

Prerequisites: inventory (`infa-inventory`), parameters (`infa-parameter-files`), table classification (`medallion-layering`). Reference while converting: `reference/transformations.md` (this folder), skill `infa-expression-language`, skill `oracle-sql-to-spark`.

## Steps
1. **Load the facts.** Read `output/inventory/mappings/<mapping>.json` and the session entry in `inventory.json` (`sessions.<name>`). Merge session `instance_overrides` over mapping attributes. Note `Treat source rows as`, each target's truncate / update options, pre/post SQL, and partitioning.
2. **Expand mapplets.** For each instance of type `Mapplet`, load `mapplets.<name>` from the inventory and inline its instances (prefix names `<mapplet_instance>__`), wiring its Input/Output transformations to the outer connectors. If reused by ≥ 3 mappings, implement it once as a function in `notebooks/<folder>/_shared/<mapplet>.py` instead.
3. **Prune.** Drop ports with no outgoing connector (and not used by another expression, a variable, a filter/join condition, or a Router group). Unconnected lookups are *not* pruned if any expression calls `:LKP.<name>`.
4. **Write the spec** from `templates/mapping_spec_template.md` into `specs/<mapping>.md`:
   - instances in `topo_order`, one row each, with the PySpark approach;
   - every expression port: Informatica expression → PySpark (via `infa-expression-language`);
   - every SQL attribute (SQ override, user-defined join, source filter, lookup override, pre/post SQL) translated via `oracle-sql-to-spark`;
   - intermediate-table decisions from `table_classification.csv`;
   - open questions (see CLAUDE.md §5). **Stop and ask** if any open question blocks correctness.
5. **Generate the notebook** from `templates/notebook_template.py` at `notebooks/<folder>/<workflow>/<session>.py`:
   - one cell per source qualifier, one block per transformation in topological order, targets in `target_load_order`;
   - each block starts with `# INFA: <instance> (<type>)`;
   - DataFrame names `df_<instance_lower>`; columns lower_snake_case;
   - sources from `stg`/`int`/`gold` per classification — never JDBC;
   - every target written with `io_delta.write_table` (truncate = overwrite, else append) or `io_delta.merge_data_driven` (Update Strategy / update-else-insert / data driven);
   - `A.source(...)`/`A.target(...)` row counts and `A.end(dbutils)` so link conditions on `TgtSuccessRows` work.
6. **Self-check** against the parity rules in CLAUDE.md §3 (empty strings, SUBSTR, Router, lookup policy, joiner sides, aggregator last-row, update strategy, sequences, variables, date formats, decimals). Then run `python -m pyflakes` or `ruff` on the notebook, and `pytest`.
7. Add the reconciliation config (`reconciliation` skill) and update the job (`workflow-to-databricks-job`).

## Session settings that change results
| Session setting | Effect in notebook |
|---|---|
| Treat source rows as = Insert / Update / Delete | All rows get that flag → append / merge-update / merge-delete |
| Treat source rows as = Data driven | Use the Update Strategy expression per row |
| Target: Truncate target table option | `mode="overwrite"` |
| Target: Insert, Update as Update / Update as Insert / Update else Insert, Delete | Options of `merge_data_driven` (`update_else_insert`) — flag combinations not covered as open questions |
| Target: Reject truncated/overflowed data | Validate lengths (`io_oracle.conform_to_oracle` does it at publish) |
| Commit interval / commit type | Not reproduced (Delta writes are atomic). Flag if the business relies on partial commits. |
| Stop on errors = N | Count row errors (failed conversions, rejects); `raise` when > N |
| Pre/Post session SQL / Pre/Post SQL on SQ/target | Translate; if it truncates/manipulates an eliminated intermediate, drop it; if it touches Oracle reporting objects, move it to the publish task `pre_sql`/`post_sql` |
| Partitioning (pass-through, key range, hash) | Not reproduced; Spark parallelises. Key-range partitions with *different* filters per partition → union of filtered reads |
| Sorted input on Aggregator/Joiner | Ignore for correctness, but note: last-row semantics depend on that sort |
