# 04 — Data type mapping

| Oracle | Informatica transformation type | Spark / Delta | Notes |
|---|---|---|---|
| `NUMBER(p,s)` p ≤ 38 | `decimal(p,s)` | `DECIMAL(p,s)` | Exact. |
| `NUMBER(p)` / `NUMBER(p,0)` p ≤ 9 | `integer` | `INT` or `DECIMAL(p,0)` | Use `INT` only if not written back with precision checks. |
| `NUMBER(p,0)` 10 ≤ p ≤ 18 | `bigint` / `decimal` | `BIGINT` | |
| `NUMBER` (no precision) | `double` or `decimal(28,?)` (check port) | `DECIMAL(38,10)` by default from JDBC | **Cast explicitly** to what the Informatica port used. If the port was `double`, use `DOUBLE`. Use `customSchema` on JDBC read to control it. |
| `FLOAT`, `BINARY_DOUBLE` | `double` | `DOUBLE` | |
| `VARCHAR2(n)`, `NVARCHAR2(n)` | `string(n)` / `nstring(n)` | `STRING` | Length not enforced in Delta — add a `CHECK (length(col) <= n)` on gold tables that are written back, or truncate deliberately like Informatica did (Informatica truncates silently on write when the port is longer). |
| `CHAR(n)` | `string(n)` | `STRING` | Values arrive **padded with spaces**. Decide `rtrim` per column in the spec. |
| `DATE` | `date/time` | `TIMESTAMP` | Oracle `DATE` has a time component. Map to `TIMESTAMP`, not `DATE`, unless the column is provably midnight-only. Use `oracle.jdbc.mapDateToTimestamp=true` (default). |
| `TIMESTAMP(n)` | `date/time` | `TIMESTAMP` | Informatica PowerCenter `date/time` holds up to nanoseconds (≥ 9.x); Spark holds microseconds. |
| `TIMESTAMP WITH TIME ZONE` | `date/time` | `TIMESTAMP` (UTC) | Set session time zone `spark.sql.session.timeZone` explicitly per job. |
| `CLOB` / `NCLOB` | `text` / `ntext` | `STRING` | |
| `BLOB`, `RAW` | `binary` | `BINARY` | |
| `ROWID` | `string` | `STRING` | Only if the mapping uses it — usually for updates; replace with the business key. |

## JDBC read settings

```python
spark.read.format("jdbc")
  .option("url", url).option("dbtable", "SCH.TBL")
  .option("user", u).option("password", p)
  .option("driver", "oracle.jdbc.OracleDriver")
  .option("fetchsize", 10000)
  .option("customSchema", "AMOUNT DECIMAL(18,2), QTY INT")       # override NUMBER defaults
  .option("sessionInitStatement",
          "ALTER SESSION SET NLS_DATE_FORMAT='YYYY-MM-DD HH24:MI:SS' TIME_ZONE='UTC'")
  .option("oracle.jdbc.timezoneAsRegion", "false")
```

## NULL and empty-string semantics

| Situation | Oracle / Informatica on Oracle | Spark | Action |
|---|---|---|---|
| Empty string written | stored as NULL | stored as `''` | `expr.oracle_empty_as_null(df)` before writing gold |
| `col = ''` predicate in SQ override | never true | true for empty strings | Rewrite as `col IS NULL` |
| `NVL(col,'')` | NULL | `''` | Drop the NVL or keep NULL |
| `LENGTH('')` | NULL | 0 | Watch derived lengths |
| Concatenation with NULL (`'A' \|\| NULL`) | `'A'` | NULL with `concat`; `'A'` with `concat_ws` | Use `expr.oracle_concat` |
