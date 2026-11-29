---
name: oracle-sql-to-spark
description: Translate Oracle SQL embedded in PowerCenter (Source Qualifier overrides, user-defined joins, source filters, lookup SQL overrides, pre/post SQL, target update overrides) and small PL/SQL blocks into Databricks Spark SQL / PySpark reading stg, int and gold Delta tables. Use whenever a mapping contains SQL text.
---

# Oracle SQL → Spark SQL

## Procedure
1. Take the SQL text from the inventory (session override wins over mapping attribute). Replace `$$PARAM` references with **bound parameters** (`:param` + `spark.sql(sql, args={...})`); never string-format values into SQL.
2. Rewrite table names: `SCHEMA.TABLE` → `{STG}.schema__table` / `{INT}.table` / `{GOLD}.table` per `table_classification.csv`. A table classified `INT_ELIMINATE` is replaced by a temp view of the producing DataFrame (`df.createOrReplaceTempView("w_x")`).
3. Translate constructs with the table below. Keep the SQL shape (CTEs, join order) so reviewers can diff against the original.
4. Make the select list match the SQ port order and names (alias every column).
5. Run the query on dev data and compare the row count with the Informatica session log count for the same business date.

## Construct map
| Oracle | Spark SQL | Note |
|---|---|---|
| `NVL(a, b)` | `coalesce(a, b)` | |
| `NVL2(a, b, c)` | `CASE WHEN a IS NOT NULL THEN b ELSE c END` | |
| `DECODE(a, s1, r1, …, d)` | `CASE WHEN a <=> s1 THEN r1 … ELSE d END` | `<=>` = Oracle DECODE's NULL-matches-NULL |
| `SYSDATE` / `SYSTIMESTAMP` | `current_timestamp()` | Session TZ is UTC in jobs — Oracle SYSDATE is DB server local time; use `from_utc_timestamp(current_timestamp(), '<tz>')` if logic depends on it |
| `TRUNC(d)` / `TRUNC(d, 'MM')` | `date_trunc('DAY', d)` / `date_trunc('MONTH', d)` | Keep TIMESTAMP type |
| `TO_DATE(s, 'fmt')` / `TO_CHAR(d, 'fmt')` | `to_timestamp(s, '<spark fmt>')` / `date_format(d, '<spark fmt>')` | Convert formats with `expr.infa_to_spark_datefmt` |
| `TO_NUMBER(s)` | `CAST(s AS DECIMAL(p,s))` | |
| `d + n` (days), `d - n` | `d + make_interval(0,0,0,n)` or `timestampadd(DAY, n, d)` | |
| `d1 - d2` (fractional days) | `(unix_timestamp(d1) - unix_timestamp(d2)) / 86400` | `datediff` returns whole days only |
| `ADD_MONTHS(d, n)` | `add_months(d, n)` | Returns DATE in Spark — add back the time part if needed |
| `MONTHS_BETWEEN`, `LAST_DAY`, `NEXT_DAY` | same names | `last_day` returns DATE |
| `SUBSTR`, `INSTR(s, x)`, `LENGTH`, `REPLACE`, `LPAD`, `RPAD`, `TRIM`, `UPPER` | same names | `INSTR` with start/occurrence → `locate` / flag |
| `a \|\| b` | `concat_ws('', a, b)` (NULL as empty) | Spark `\|\|` returns NULL if any side is NULL |
| `REGEXP_LIKE(s, p)` / `REGEXP_SUBSTR` / `REGEXP_REPLACE` | `s RLIKE p` / `regexp_extract(s, p, 0)` / `regexp_replace` | |
| `LISTAGG(x, ',') WITHIN GROUP (ORDER BY y)` | `array_join(transform(array_sort(collect_list(struct(y, x))), e -> e.x), ',')` | |
| `GREATEST/LEAST` | same | Spark ignores NULLs; Oracle returns NULL — add `CASE WHEN a IS NULL OR b IS NULL THEN NULL …` if it matters |
| `ROWNUM <= n` | `LIMIT n` (with explicit `ORDER BY` if Oracle query ordered in a subquery) | ROWNUM without ORDER BY is arbitrary in both |
| `ROWNUM` as a column | `row_number() OVER (ORDER BY <something deterministic>)` | |
| `FETCH FIRST n ROWS ONLY` | `LIMIT n` | |
| `a.x = b.x(+)` | `a LEFT JOIN b ON a.x = b.x` | Move `(+)` filter predicates into the ON clause |
| `MINUS` | `EXCEPT DISTINCT` (`MINUS` also accepted) | |
| `CONNECT BY` / `START WITH` | Recursive CTE if your runtime supports it, else iterative DataFrame loop (bounded depth) | Flag |
| `MERGE INTO … USING …` | Delta `MERGE INTO` | Same syntax family; `DELETE WHERE` in Oracle's update branch → separate `WHEN MATCHED AND … THEN DELETE` |
| `seq.NEXTVAL` | IDENTITY column or `transforms.assign_sequence` | |
| `FROM DUAL` | drop the FROM clause | |
| Hints `/*+ … */` | remove | |
| `col = ''` | `col IS NULL` | Oracle: '' is NULL |
| `ROWID` | business key | |
| `USER`, `SYS_CONTEXT(...)` | job parameter / `current_user()` | |
| Implicit string↔number/date conversion | explicit `CAST` | ANSI mode raises on bad casts |
| Analytic functions (`ROW_NUMBER`, `RANK`, `LAG`, `SUM() OVER`) | same | `RANGE BETWEEN` with intervals: check support |
| `PIVOT/UNPIVOT` | `PIVOT` / `stack()` or `UNPIVOT` | |

## Pre/Post SQL and PL/SQL
- `TRUNCATE TABLE x` before load → write mode overwrite (or nothing, if `x` is eliminated).
- `DELETE FROM x WHERE <cond>` → Delta `DELETE` on the gold table before the load (same predicate).
- Index drop/rebuild, `ANALYZE`/`DBMS_STATS`, `ALTER SESSION` → drop from the notebook; Oracle-side index/stats handling moves to the publish task (`post_sql`, `gather_stats`).
- `BEGIN … END;` / procedure calls → re-implement the logic in PySpark; if it maintains Oracle-only objects, run it in the publish task after the swap. Flag either way.
