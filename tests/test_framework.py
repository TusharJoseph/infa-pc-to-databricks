from datetime import datetime
from decimal import Decimal

import pytest

from infa2dbx import params
from infa2dbx.expr import infa_to_spark_datefmt
from infa2dbx.io_oracle import OraColumn, jdbc_url_to_dsn


# ------------------------------------------------------------------ pure Python
@pytest.mark.parametrize("infa,spark_fmt", [
    ("MM/DD/YYYY HH24:MI:SS", "MM/dd/yyyy HH:mm:ss"),
    ("YYYYMMDD", "yyyyMMdd"),
    ("DD-MON-YY", "dd-MMM-yy"),
    ("DD-MON-RR HH12:MI AM", "dd-MMM-yy hh:mm a"),
    ('YYYY"T"HH24MISS', "yyyy'T'HHmmss"),
    ("YYYY-MM-DD HH24:MI:SS.US", "yyyy-MM-dd HH:mm:ss.SSSSSS"),
])
def test_datefmt(infa, spark_fmt):
    assert infa_to_spark_datefmt(infa) == spark_fmt


def test_datefmt_unsupported():
    with pytest.raises(ValueError):
        infa_to_spark_datefmt("J")


def test_params():
    assert params.substitute("x > '$$D' AND y = $$N", {"D": "1", "N": "2"}) == "x > '1' AND y = 2"
    with pytest.raises(KeyError):
        params.substitute("$$MISSING", {})
    assert params.as_timestamp("11/28/2026 00:00:00") == datetime(2026, 11, 28)
    assert params.as_timestamp("11/28/2026") == datetime(2026, 11, 28)


def test_dsn():
    assert jdbc_url_to_dsn("jdbc:oracle:thin:@//db:1521/ORCLPDB") == "db:1521/ORCLPDB"
    assert jdbc_url_to_dsn("jdbc:oracle:thin:@db:1521:ORCL") == "db:1521/ORCL"


# ------------------------------------------------------------------ Spark
def test_expr_shims(spark):
    from pyspark.sql import functions as F
    from infa2dbx import expr

    df = spark.createDataFrame([("  ab", "RET", None, "11/28/2026 13:05:00"), ("xyz", "OK ", 5, "bad")],
                               "s string, st string, n int, d string")
    r = df.select(
        expr.infa_substr("s", 0, 3).alias("sub0"),
        expr.infa_substr("s", -2).alias("subneg"),
        expr.iif(F.col("n").isNull(), 0, F.col("n")).alias("iif"),
        expr.decode("st", "RET", "R", None, "N", "O").alias("dec"),
        expr.infa_ltrim("s", " a").alias("lt"),
        expr.is_spaces(F.lit("   ")).alias("sp"),
        expr.oracle_concat(F.col("n").cast("string"), F.lit(None).cast("string")).alias("cat"),
        expr.infa_to_date("d").alias("dt"),
        expr.is_number(F.lit(" -1.5e3 ")).alias("num"),
    ).collect()
    assert r[0]["sub0"] == "  a" and r[0]["subneg"] == "ab"
    assert r[0]["iif"] == 0 and r[1]["iif"] == 5
    assert r[0]["dec"] == "R" and r[1]["dec"] == "O"
    assert r[0]["lt"] == "b"
    assert r[0]["sp"] is True and r[0]["num"] is True
    assert r[0]["cat"] is None and r[1]["cat"] == "5"
    assert r[0]["dt"] == datetime(2026, 11, 28, 13, 5) and r[1]["dt"] is None


def test_dates(spark):
    from pyspark.sql import functions as F
    from infa2dbx import expr

    df = spark.createDataFrame([(datetime(2026, 1, 31, 10, 30),)], "d timestamp")
    r = df.select(
        expr.add_to_date("d", "MM", 1).alias("m1"),
        expr.add_to_date("d", "DD", 2).alias("d2"),
        expr.infa_trunc_date("d", "MM").alias("tm"),
        expr.date_diff(F.lit(datetime(2026, 2, 1, 10, 30)), "d", "DD").alias("dd"),
    ).first()
    assert r["m1"] == datetime(2026, 2, 28, 10, 30)
    assert r["d2"] == datetime(2026, 2, 2, 10, 30)
    assert r["tm"] == datetime(2026, 1, 1)
    assert r["dd"] == 1.0


def test_empty_as_null(spark):
    from infa2dbx.expr import oracle_empty_as_null

    df = oracle_empty_as_null(spark.createDataFrame([("", "a")], "x string, y string"))
    assert df.first().asDict() == {"x": None, "y": "a"}


def test_lookup_policies(spark):
    from infa2dbx import transforms

    src = spark.createDataFrame([(1,), (2,), (3,)], "cid int")
    lkp = spark.createDataFrame([(1, "N", 1), (1, "S", 2), (2, "E", 1)], "cid int, region string, ver int")
    first = {r.cid: r.region for r in transforms.lookup(src, lkp, [("cid", "=", "cid")], ["region"],
                                                       "Use First Value", order_by=["cid", "region"]).collect()}
    last = {r.cid: r.region for r in transforms.lookup(src, lkp, [("cid", "=", "cid")], ["region"],
                                                      "Use Last Value", order_by=["cid", "region"]).collect()}
    assert first == {1: "N", 2: "E", 3: None}
    assert last == {1: "S", 2: "E", 3: None}
    allrows = transforms.lookup(src, lkp, [("cid", "=", "cid")], ["region"], "Return All", broadcast=False)
    assert allrows.count() == 4
    with pytest.raises(ValueError):
        transforms.lookup(src, lkp, [("cid", ">=", "cid")], ["region"], "Report Error")
    # non-equi range lookup, last by ver
    rng = transforms.lookup(src, lkp, [("cid", ">=", "cid")], ["region"], "Use Last Value", order_by=["ver", "cid"])
    assert {r.cid: r.region for r in rng.collect()}[3] == "S"


def test_router_not_exclusive(spark):
    from pyspark.sql import functions as F
    from infa2dbx import transforms

    df = spark.createDataFrame([(5,), (-1,), (None,)], "v int")
    g = transforms.route(df, {"POS": F.col("v") > 0, "ANY": F.col("v") > -10}, default_group="DEFAULT")
    assert g["POS"].count() == 1 and g["ANY"].count() == 2 and g["DEFAULT"].count() == 1


def test_sequence_and_agg_last(spark):
    from infa2dbx import transforms

    df = spark.createDataFrame([("a", 1, "x"), ("a", 2, "y"), ("b", 1, "z")], "k string, seq int, v string")
    seq = transforms.assign_sequence(df, "sk", 101, ["k", "seq"])
    assert sorted(r.sk for r in seq.collect()) == [101, 102, 103]
    agg = {r.k: r.v for r in df.groupBy("k").agg(transforms.agg_last("v", "seq").alias("v")).collect()}
    assert agg == {"a": "y", "b": "z"}


def test_conform_to_oracle(spark):
    from infa2dbx.io_oracle import conform_to_oracle

    cols = [OraColumn("SALES_DT", "DATE", None, None, None, False, False),
            OraColumn("REGION", "VARCHAR2", None, None, 3, False, False),
            OraColumn("TOTAL_AMOUNT", "NUMBER", 18, 2, None, True, False)]
    df = spark.createDataFrame([(datetime(2026, 1, 1), "N", 1.234, "r1")],
                               "sales_dt timestamp, region string, total_amount double, _run_id string")
    out = conform_to_oracle(df, cols)
    assert out.columns == ["SALES_DT", "REGION", "TOTAL_AMOUNT"]
    assert out.first()["TOTAL_AMOUNT"] == Decimal("1.23")
    with pytest.raises(ValueError, match="exceed"):
        conform_to_oracle(spark.createDataFrame([(datetime(2026, 1, 1), "LONG", 1.0)],
                                                "sales_dt timestamp, region string, total_amount double"), cols)
    with pytest.raises(ValueError, match="NOT NULL"):
        conform_to_oracle(df.drop("region"), cols)


def test_recon(spark):
    from infa2dbx.recon import compare

    legacy = spark.createDataFrame([("A", 1.0, "x "), ("B", 2.0, "y")], "K string, AMT double, T string")
    new = spark.createDataFrame([("A", 1.0, "x"), ("B", 2.5, "y"), ("C", 0.0, "")], "k string, amt double, t string")
    res = {c.name: c for c in compare(legacy, new, keys=["K"], numeric_cols=["AMT"])}
    assert not res["row_count"].passed
    assert res["keys_only_in_new"].new == "1"
    assert not res["sum_amt"].passed
    assert res["row_hash_mismatch"].new == "1"   # B differs; A equal after rtrim normalisation
