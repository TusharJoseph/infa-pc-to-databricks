# Transformation reference — PowerCenter → PySpark

Imports assumed: `from pyspark.sql import functions as F, Window` and `from infa2dbx import expr, transforms, io_delta`.

## Source Qualifier
| Attribute | Translation |
|---|---|
| none set | `spark.table(f"{STG}.<schema>__<table>")` selecting the connected ports |
| `Sql Query` (override) | `spark.sql(...)` translated by `oracle-sql-to-spark`, table names rewritten to stg/int/gold. Port order in the override = SQ port order: alias columns explicitly. |
| `User Defined Join` | join condition between associated sources (SQ with multiple sources) |
| `Source Filter` | `.filter(<translated>)` / `WHERE` |
| `Select Distinct = YES` | `.distinct()` |
| `Number Of Sorted Ports = n` | `ORDER BY` first n ports — only matters if downstream semantics depend on order (Aggregator last-row, Expression variables carrying values across rows, Rank ties, Sequence order) |
| `Pre SQL` / `Post SQL` | see SKILL.md session table |

Multiple sources in one SQ without a user-defined join → Informatica generates a join on the PK/FK keys defined in the source definitions; reproduce from `sources.<name>.fields[].key`.

## Expression
`select` / `withColumn` per output port. **Variable ports** (`LOCAL VARIABLE`) are evaluated top-to-bottom per row and **keep their value from the previous row** when referenced before assignment — e.g. `v_prev_key = v_key` patterns used for change detection or running totals. Translate those with window functions (`F.lag`, cumulative `F.sum` over `Window.orderBy(<SQ sort>)`); they need a deterministic order — flag if none exists.

## Filter
`df.filter(F.coalesce(<cond>, F.lit(False)))` — a NULL condition drops the row.

## Lookup (connected)
```python
df = transforms.lookup(df_in, spark.table(f"{STG}.x"), [("in_col", "=", "LKP_COL"), ("in_dt", ">=", "EFF_FROM")],
                       return_cols=["RET"], policy="Use First Value", order_by=[<all lookup ports in port order>])
```
- `Lookup Sql Override` → build the lookup DataFrame with the translated SQL (keep its ORDER BY if any — it defines First/Last; an override ending in `--` suppresses Informatica's generated ORDER BY).
- `Lookup Source Filter` → filter the lookup DataFrame.
- Non-equality conditions take the general (slower) path in `transforms.lookup`.
- Dynamic lookup cache (`Dynamic Lookup Cache = YES`, `NewLookupRow` port): rows inserted into the cache during the run are visible to later rows. Usually used for SCD/dedup within a load — re-design as a MERGE with a pre-deduplicated source; **flag in spec**.
- Persistent cache / named cache: ignore (performance only), unless the cache file is refreshed on a different schedule than the table — then the data may differ: flag.

## Lookup (unconnected, `:LKP.name(args)` in expressions)
Translate as a left join of the lookup DataFrame on the call arguments, then use the return column where the expression used the call. If the call sits inside `IIF`, the join is still unconditional; only the use is conditional. Multiple calls with different arguments → one join per distinct argument set, with suffixed column names.

## Joiner
| Join Type | PySpark (`detail` = pipeline without MASTER ports) |
|---|---|
| Normal Join | `detail.join(master, cond, "inner")` |
| Master Outer Join | `detail.join(master, cond, "left")` — keeps all detail rows |
| Detail Outer Join | `detail.join(master, cond, "right")` — keeps all master rows |
| Full Outer Join | `"full"` |

Master ports have `porttype` containing `MASTER`. Join Condition supports only `=` and AND. NULL keys never match (same as Spark `==`). Broadcast the master when small.

## Aggregator
- Group-by ports: `expressiontype = GROUPBY`; their expression (if any) is the grouping expression.
- Aggregate ports: `SUM, COUNT, AVG, MAX, MIN, FIRST, LAST, MEDIAN, PERCENTILE, STDDEV, VARIANCE`. Nested (`MAX(COUNT(x))`) → two-level aggregation. Conditional (`SUM(x, cond)`) → `F.sum(F.when(cond, x))`.
- Non-aggregated output ports without GROUPBY → **value from the last row** of the group: `transforms.agg_last(col, order_col)`; requires an order column (e.g. a sequence captured at ingest). If none: flag.
- No group-by ports → single output row (last row's non-aggregates).
- `COUNT(*)` counts rows; `COUNT(col)` counts non-NULL.

## Router
```python
g = transforms.route(df, {"G1": cond1, "G2": cond2}, default_group="DEFAULT1")
```
Groups are **not exclusive**. Output port names are suffixed (`REGION1`, `REGION3`); map back through `ref_field`.

## Sorter
`orderBy` only if order matters downstream; `Distinct = YES` → `dropDuplicates()` on all ports. Case-sensitive option matters for string ordering: `F.lower` when case-insensitive.

## Rank
`row_number()` / `rank()` over `Window.partitionBy(<group by ports>).orderBy(<rank port> desc|asc)`; keep `<= N`. Informatica Rank assigns `RANKINDEX` with ties broken arbitrarily → use `row_number` and document the tiebreaker.

## Union
`unionByName(..., allowMissingColumns=False)` — Union = UNION ALL (no dedup).

## Normalizer
`F.explode(F.array(...))` / `stack()` with `GCID` (generated column id) and `GK` (generated key) emulated by `posexplode` and a sequence. For COBOL sources: flag.

## Update Strategy
```python
df = transforms.flag_rows(df, F.when(cond, transforms.DD_UPDATE).otherwise(transforms.DD_INSERT))
io_delta.merge_data_driven(df, f"{GOLD}.t", keys=[...], run_id=A.run_id, rejects_table=f"{INT}.t_rejects")
```
Keys = target definition primary-key fields (`targets.<name>.fields[].key == "PRIMARY KEY"`), or the session's *Target update override* WHERE clause.

## Sequence Generator
Connected `NEXTVAL` → `transforms.assign_sequence(df, "sk", start_with=<current max + increment>)`. Read the current value from the gold table (`max(sk)`), not from the repository. `CURRVAL` = `NEXTVAL + increment` semantics: flag. If the key is published to Oracle and Oracle also generates keys from a sequence elsewhere: **flag** (key collisions).

## Transaction Control
Commit/rollback per row group → usually only matters for file targets; flag.

## Stored Procedure
Connected/unconnected calls to Oracle PL/SQL per row → re-implement the procedure logic in PySpark (preferred) or, if it must run in Oracle, move to the publish phase. Always flag; never call Oracle per row from Spark.

## SQL transformation, Java, Custom, External Procedure, XML, HTTP, Web Service
Manual design; describe behaviour in the spec and get sign-off.
