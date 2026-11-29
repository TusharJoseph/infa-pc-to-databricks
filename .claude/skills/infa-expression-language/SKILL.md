---
name: infa-expression-language
description: Reference for translating Informatica PowerCenter transformation-language expressions (IIF, DECODE, SUBSTR, TO_DATE, ADD_TO_DATE, :LKP calls, SETMAXVARIABLE, ERROR/ABORT, DD_ constants) into PySpark Column expressions with identical semantics, using the infa2dbx.expr shims. Use when translating any expression, filter, join, router or update-strategy condition.
---

# Informatica expressions → PySpark

Always prefer the shim in `infa2dbx.expr` when one exists; it encodes the semantics below and is unit-tested. Port names become lower-case column names. `F` = `pyspark.sql.functions`.

## Engine-level semantics first
- **NULL**: arithmetic and comparisons with NULL yield NULL; a NULL condition in IIF/Filter/Router is FALSE. The Integration Service option *Treat null in comparison operators as* (NULL / HIGH / LOW) can change this — check the IS config if results differ.
- **High precision**: when the session's *Enable high precision* is **off** (the default), Informatica processes `decimal` ports as double (≈15 significant digits). Reproduce with `DOUBLE` for those ports if reconciliation shows last-digit differences; with it **on**, use `DECIMAL(p,s)`.
- **Trailing spaces**: string comparisons on `CHAR` sources may be affected by the IS option *TreatCHARasCHARonRead*; trim explicitly when the source is `CHAR(n)`.
- **SESSSTARTTIME / SYSDATE**: SESSSTARTTIME is constant for the whole session; SYSDATE changes per row. Capture `sess_start = F.lit(datetime.now(timezone.utc))` once at notebook start; use it for both unless per-row time matters.

## Function map
| Informatica | PySpark | Notes |
|---|---|---|
| `IIF(c, a, b)` | `expr.iif(c, a, b)` | Omitted `b` returns the datatype default in Informatica (0, '', NULL) — pass it explicitly |
| `DECODE(v, s1, r1, …, d)` | `expr.decode(v, s1, r1, …, d)` | Null-safe equality; `DECODE(TRUE, c1, r1, c2, r2, d)` = `F.when(c1, r1).when(c2, r2).otherwise(d)` |
| `IN(v, a, b, …)` | `F.col(v).isin(a, b, …)` | Case flag `0` → compare `F.lower` |
| `CHOOSE(i, a, b, …)` | `F.element_at(F.array(a, b, …), i)` | |
| `ISNULL(x)` | `F.col(x).isNull()` | |
| `IS_SPACES(x)` / `IS_NUMBER(x)` / `IS_DATE(x, fmt)` | `expr.is_spaces` / `expr.is_number` / `expr.infa_to_date(x, fmt).isNotNull()` | |
| `LTRIM(x [, set])` / `RTRIM` | `expr.infa_ltrim` / `expr.infa_rtrim` | Trim *set* is a set of characters, not a string |
| `SUBSTR(x, s [, n])` | `expr.infa_substr(x, s, n)` | 0 → 1, negative from end |
| `INSTR(x, s [, start])` | `expr.infa_instr` | occurrence argument → flag |
| `LENGTH(x)` | `F.length(x)` | |
| `CONCAT(a, b)`, `a \|\| b` | `expr.oracle_concat(a, b)` | NULL treated as empty |
| `UPPER/LOWER` | `F.upper/F.lower` | |
| `INITCAP(x)` | `F.initcap(x)` | Spark capitalises only after spaces; Informatica after any non-alphanumeric — check data |
| `LPAD/RPAD(x, n, p)` | `F.lpad/F.rpad` | Both truncate when `n < length` |
| `REPLACECHR(case, x, old, new)` | `F.translate(x, old, new*len(old))` (single new char) or `F.regexp_replace(x, "[old]", new)`; `new` NULL/'' → delete chars | case = 0 → use `(?i)` regex |
| `REPLACESTR(case, x, old1, old2, …, new)` | chained `F.regexp_replace` with `re.escape` | Replacements are not re-scanned |
| `REG_MATCH(x, p)` | `F.col(x).rlike("^(?:" + p + ")$")` | Must match the whole string |
| `REG_EXTRACT(x, p, n)` | `F.regexp_extract(x, p, n)` | Returns '' (→ NULL) on no match |
| `REG_REPLACE(x, p, r)` | `F.regexp_replace(x, p, r)` | Back-references `$1` same |
| `TO_CHAR(number)` | `F.col(x).cast("string")` | Scale/trailing zeros may differ — reconcile |
| `TO_CHAR(date, fmt)` | `expr.infa_to_char_date(x, fmt)` | |
| `TO_DATE(x [, fmt])` | `expr.infa_to_date(x, fmt)` | Default fmt `MM/DD/YYYY HH24:MI:SS`; bad values = row error in Informatica → reject |
| `TO_DECIMAL(x, s)` / `TO_FLOAT` | `.cast(f"decimal(28,{s})")` / `.cast("double")` | Non-numeric → NULL in Spark (non-ANSI), row error in Informatica |
| `TO_INTEGER(x [, TRUE])` / `TO_BIGINT` | `.cast("double").cast("int"/"bigint")` | Default truncates; flag `FALSE` rounds → `F.round` first |
| `ROUND(n, d)` / `TRUNC(n, d)` | `F.round(n, d)` / `F.when(n >= 0, F.floor(n*10**d)).otherwise(F.ceil(n*10**d)) / 10**d` | Both round half away from zero |
| `TRUNC(date, fmt)` | `expr.infa_trunc_date(x, fmt)` | |
| `ADD_TO_DATE(d, fmt, n)` | `expr.add_to_date(d, fmt, n)` | |
| `DATE_DIFF(d1, d2, fmt)` | `expr.date_diff(d1, d2, fmt)` | Fractional result |
| `GET_DATE_PART(d, fmt)` | `F.year/F.month/F.dayofmonth/F.hour/F.minute/F.second` | |
| `LAST_DAY(d)` | `F.last_day(d).cast("timestamp")` | Informatica keeps time of day; Spark returns date |
| `DATE_COMPARE(a, b)` | `F.signum(a.cast("double") - b.cast("double")).cast("int")` | -1/0/1 |
| `SYSDATE`, `SYSTIMESTAMP`, `SESSSTARTTIME` | see engine semantics above | |
| `ABS, CEIL, FLOOR, POWER, SQRT, EXP, LN, LOG` | same-named `F.` functions | `LOG(base, x)` → `F.log(base, x)` |
| `MOD(a, b)` | `F.col(a) % F.col(b)` | Division by zero behaviour differs by engine setting — guard with `iif(b == 0, …)` |
| `MD5`, `CRC32`, `SOUNDEX` | `F.md5`, `F.crc32`, `F.soundex` | |
| `GREATEST/LEAST` | `F.greatest/F.least` | Spark skips NULLs; Informatica returns NULL if any arg is NULL (unless configured) — wrap with a NULL check |
| `DD_INSERT/DD_UPDATE/DD_DELETE/DD_REJECT` | `transforms.DD_*` (0/1/2/3) | |
| `:LKP.lkp_name(args)` | left join, see transformations reference | |
| `:SP.proc(args)` | flag (stored procedure) | |
| `SETMAXVARIABLE($$V, x)` / `SETMINVARIABLE` / `SETCOUNTVARIABLE` / `SETVARIABLE` | aggregate over the DataFrame after targets succeed → `watermark.set_if_succeeded(..., aggregation="MAX"/"MIN"/…)` | Returns the current value in Informatica — the expression's own output is usually unused |
| `ERROR('msg')` | row goes to rejects: add `_error` column, split DataFrame | Session *Stop on errors* threshold applies |
| `ABORT('msg')` | `if df.filter(cond).limit(1).count(): raise RuntimeError(msg)` | Informatica stops after rows already committed — Delta: nothing committed |

## Operators
`=` → `==`; `<>`/`!=` → `!=`; `AND/OR/NOT` → `& | ~` (parenthesise!); `||` → `expr.oracle_concat`; `/` on integers → cast to decimal first if the port is decimal.

## Translation procedure
1. Tokenise mentally: ports → `F.col("port_lower")`, string literals in single quotes, `$$PARAM` → Python value from `P` (`F.lit(P["PARAM"])`), variables `v_*` → inline the variable's expression (or a window function if it carries state across rows).
2. Map functions with the table; nest exactly as written.
3. Cast the result to the **port datatype/precision** (`decimal(p,s)`, `string`, `timestamp`, `int`) — Informatica implicitly converts to the port type.
4. Write both forms into the spec's expression table.
