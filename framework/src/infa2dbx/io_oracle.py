"""Oracle ingest (source → stg Delta) and gold publish (gold Delta → Oracle).

Secrets (scope per environment, e.g. ``oracle-src-dev``):
    url       jdbc:oracle:thin:@//host:1521/SERVICE
    user      schema / service account
    password
    dsn       optional; python-oracledb DSN (host:port/service). Derived from ``url`` if missing.

Publishing uses Spark JDBC for the bulk write and python-oracledb (thin mode) for control SQL,
which works on clusters where py4j access to the JVM is blocked.
"""
from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable, Literal, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, DoubleType, StringType, TimestampType

from .expr import oracle_empty_as_null
from .io_delta import TECH_COLS

Strategy = Literal["truncate_insert", "stage_swap", "partition_exchange"]
DRIVER = "oracle.jdbc.OracleDriver"


@dataclass
class OracleConn:
    url: str
    user: str
    password: str = field(repr=False)
    dsn: str | None = None

    @classmethod
    def from_secrets(cls, dbutils: Any, scope: str) -> "OracleConn":
        g = lambda k: dbutils.secrets.get(scope, k)  # noqa: E731
        try:
            dsn = g("dsn")
        except Exception:
            dsn = None
        return cls(url=g("url"), user=g("user"), password=g("password"), dsn=dsn)

    def jdbc_options(self, **extra: Any) -> dict[str, str]:
        opts = {
            "url": self.url, "user": self.user, "password": self.password, "driver": DRIVER,
            "oracle.jdbc.timezoneAsRegion": "false",
        }
        opts.update({k: str(v) for k, v in extra.items() if v is not None})
        return opts

    def oracledb_dsn(self) -> str:
        if self.dsn:
            return self.dsn
        return jdbc_url_to_dsn(self.url)

    def connect(self):  # pragma: no cover - needs a database
        import oracledb
        return oracledb.connect(user=self.user, password=self.password, dsn=self.oracledb_dsn())


def jdbc_url_to_dsn(url: str) -> str:
    """jdbc:oracle:thin:@//host:port/service → host:port/service ; @host:port:SID → host:port/SID ;
    @(DESCRIPTION=...) passes through."""
    m = re.match(r"jdbc:oracle:thin:@(.*)$", url.strip(), re.I)
    if not m:
        raise ValueError(f"Not an Oracle thin JDBC URL: {url}")
    rest = m.group(1)
    if rest.startswith("("):
        return rest
    rest = rest.lstrip("/")
    m2 = re.match(r"([^:/]+):(\d+):([^/]+)$", rest)  # host:port:SID
    if m2:
        return f"{m2.group(1)}:{m2.group(2)}/{m2.group(3)}"
    return rest


# --------------------------------------------------------------------------- ingest
def read_table(spark: SparkSession, conn: OracleConn, table: str | None = None, query: str | None = None,
               partition_column: str | None = None, lower_bound: Any = None, upper_bound: Any = None,
               num_partitions: int = 8, fetchsize: int = 10000, custom_schema: str | None = None,
               session_init: str = "ALTER SESSION SET TIME_ZONE = 'UTC'") -> DataFrame:
    """Read an Oracle table or query. Use ``partition_column`` (numeric/date) for large tables."""
    if bool(table) == bool(query):
        raise ValueError("Pass exactly one of table / query")
    opts = conn.jdbc_options(fetchsize=fetchsize, customSchema=custom_schema, sessionInitStatement=session_init)
    if table:
        opts["dbtable"] = table
    else:
        opts["query"] = query
    if partition_column:
        if query:
            opts.pop("query")
            opts["dbtable"] = f"({query}) q"
        opts.update(partitionColumn=partition_column, lowerBound=str(lower_bound),
                    upperBound=str(upper_bound), numPartitions=str(num_partitions))
    return spark.read.format("jdbc").options(**opts).load()


def ingest_to_stg(spark: SparkSession, conn: OracleConn, oracle_table: str, delta_table: str, run_id: str,
                  predicate: str | None = None, **read_kwargs: Any) -> int:
    """Copy an Oracle source table (optionally filtered) into a stg Delta table (overwrite)."""
    from .io_delta import write_table

    if predicate:
        df = read_table(spark, conn, query=f"SELECT * FROM {oracle_table} WHERE {predicate}", **read_kwargs)
    else:
        df = read_table(spark, conn, table=oracle_table, **read_kwargs)
    df = df.toDF(*[c.lower() for c in df.columns])
    return write_table(df, delta_table, run_id, mode="overwrite")


# --------------------------------------------------------------------------- publish
@dataclass
class OraColumn:
    name: str
    data_type: str
    precision: int | None
    scale: int | None
    char_length: int | None
    nullable: bool
    has_default: bool


def get_oracle_columns(conn: OracleConn, owner: str, table: str) -> list[OraColumn]:  # pragma: no cover
    sql = """SELECT column_name, data_type, data_precision, data_scale, char_length,
                    nullable, CASE WHEN data_default IS NULL THEN 0 ELSE 1 END
             FROM all_tab_columns WHERE owner = :o AND table_name = :t ORDER BY column_id"""
    with conn.connect() as c, c.cursor() as cur:
        cur.execute(sql, o=owner.upper(), t=table.upper())
        rows = cur.fetchall()
    if not rows:
        raise ValueError(f"Oracle table {owner}.{table} not found or not visible to {conn.user}")
    return [OraColumn(r[0], r[1], r[2], r[3], r[4], r[5] == "Y", bool(r[6])) for r in rows]


def _spark_type(col: OraColumn):
    t = col.data_type.upper()
    if t == "NUMBER":
        if col.precision is None:
            return None  # keep incoming numeric type
        return DecimalType(col.precision, col.scale or 0)
    if t in ("FLOAT", "BINARY_DOUBLE", "BINARY_FLOAT"):
        return DoubleType()
    if t == "DATE" or t.startswith("TIMESTAMP"):
        return TimestampType()
    if t in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR", "CLOB", "NCLOB", "VARCHAR"):
        return StringType()
    return None


def conform_to_oracle(df: DataFrame, ora_cols: Sequence[OraColumn], check_lengths: bool = True) -> DataFrame:
    """Shape a gold DataFrame to an existing Oracle table: drop technical columns, upper-case names,
    order and cast columns as in Oracle, empty strings → NULL, fail on missing required columns or
    over-length strings."""
    df = df.drop(*[c for c in df.columns if c in TECH_COLS or c.startswith("_dd_")])
    df = df.toDF(*[c.upper() for c in df.columns])
    have = set(df.columns)
    missing_required = [c.name for c in ora_cols if c.name not in have and not c.nullable and not c.has_default]
    if missing_required:
        raise ValueError(f"DataFrame lacks NOT NULL Oracle columns without defaults: {missing_required}")
    extra = sorted(have - {c.name for c in ora_cols})
    if extra:
        raise ValueError(f"DataFrame has columns not in the Oracle table: {extra}")
    exprs = []
    for c in ora_cols:
        if c.name not in have:
            continue
        st = _spark_type(c)
        exprs.append(F.col(c.name).cast(st).alias(c.name) if st is not None else F.col(c.name))
    out = oracle_empty_as_null(df.select(*exprs))
    if check_lengths:
        limits = {c.name: c.char_length for c in ora_cols
                  if c.name in have and c.char_length and c.data_type.upper() in ("VARCHAR2", "NVARCHAR2", "CHAR", "NCHAR")}
        if limits:
            row = out.agg(*[F.max(F.length(n)).alias(n) for n in limits]).first()
            too_long = {n: (row[n], lim) for n, lim in limits.items() if row[n] is not None and row[n] > lim}
            if too_long:
                raise ValueError(f"Values exceed Oracle column length (max_found, limit): {too_long}")
    return out


def _jdbc_write(df: DataFrame, conn: OracleConn, table: str, num_partitions: int, batchsize: int) -> None:
    (df.repartition(num_partitions).write.format("jdbc")
       .options(**conn.jdbc_options(dbtable=table, truncate="true", batchsize=batchsize,
                                    isolationLevel="READ_COMMITTED", numPartitions=num_partitions))
       .mode("overwrite")  # with truncate=true: TRUNCATE + INSERT, table DDL/grants/indexes preserved
       .save())


def publish_table(df: DataFrame, conn: OracleConn, oracle_table: str, strategy: Strategy = "stage_swap",
                  stage_suffix: str = "_DBX_STG", partition_name: str | None = None,
                  num_partitions: int = 8, batchsize: int = 10000, gather_stats: bool = False,
                  pre_sql: Iterable[str] = (), post_sql: Iterable[str] = (),
                  ora_cols: Sequence[OraColumn] | None = None) -> dict[str, Any]:  # pragma: no cover
    """Overwrite an existing Oracle table with ``df`` without changing its DDL. See docs/06."""
    owner, _, table = oracle_table.upper().rpartition(".")
    if not owner:
        raise ValueError("oracle_table must be SCHEMA.TABLE")
    ora_cols = ora_cols or get_oracle_columns(conn, owner, table)
    data = conform_to_oracle(df, ora_cols)
    expected = data.count()
    col_list = ", ".join(f'"{c}"' for c in data.columns)
    stage = f"{owner}.{table}{stage_suffix}"

    with conn.connect() as c:
        with c.cursor() as cur:
            for s in pre_sql:
                cur.execute(s)
        c.commit()

    if strategy == "truncate_insert":
        _jdbc_write(data, conn, oracle_table, num_partitions, batchsize)
    elif strategy in ("stage_swap", "partition_exchange"):
        _jdbc_write(data, conn, stage, num_partitions, batchsize)
        with conn.connect() as c, c.cursor() as cur:
            cur.execute(f"SELECT COUNT(*) FROM {stage}")
            staged = cur.fetchone()[0]
            if staged != expected:
                raise RuntimeError(f"Stage count {staged} != expected {expected}; target untouched")
            if strategy == "stage_swap":
                cur.execute(f"DELETE FROM {oracle_table}")
                cur.execute(f"INSERT INTO {oracle_table} ({col_list}) SELECT {col_list} FROM {stage}")
                c.commit()  # readers switch from old to new data atomically here
            else:
                if not partition_name:
                    raise ValueError("partition_exchange needs partition_name")
                cur.execute(f"ALTER TABLE {oracle_table} EXCHANGE PARTITION {partition_name} "
                            f"WITH TABLE {stage} INCLUDING INDEXES WITHOUT VALIDATION")
    else:
        raise ValueError(f"Unknown strategy {strategy}")

    with conn.connect() as c, c.cursor() as cur:
        for s in post_sql:
            cur.execute(s)
        if gather_stats:
            cur.callproc("DBMS_STATS.GATHER_TABLE_STATS", [owner, table])
        cur.execute(f"SELECT COUNT(*) FROM {oracle_table}")
        actual = cur.fetchone()[0]
        c.commit()
    if actual != expected:
        raise RuntimeError(f"Published {oracle_table}: Oracle has {actual} rows, Delta had {expected}")
    return {"table": oracle_table, "strategy": strategy, "rows": actual}
