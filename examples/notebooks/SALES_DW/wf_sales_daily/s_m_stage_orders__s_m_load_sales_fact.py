# Databricks notebook source
# =============================================================================================
# Sessions  : s_m_stage_orders + s_m_load_sales_fact (merged)     Workflow : wf_sales_daily
# Mappings  : m_stage_orders, m_load_sales_fact                  Folder   : SALES_DW
# Source XML: samples/wf_sales_daily.xml
# Spec      : examples/specs/m_stage_orders__m_load_sales_fact.md
#
# DWH.W_ORDER_ENRICHED was an Oracle work table written by s_m_stage_orders and read only by
# s_m_load_sales_fact → classified INT_ELIMINATE. It is now the DataFrame df_w_order_enriched.
# Decision dec_has_rows ($s_m_stage_orders.TgtSuccessRows > 0) is an in-notebook guard.
# =============================================================================================

# COMMAND ----------
# 1. Parameters & audit
from pyspark.sql import functions as F
from infa2dbx import params, expr, transforms, io_delta, audit

P = params.get_params(dbutils, {
    "catalog": "dw_dev",
    "run_id": "",
    "LAST_EXTRACT_DT": "01/01/1900 00:00:00",   # $$LAST_EXTRACT_DT (session scope in .prm)
})
CAT = P["catalog"]
STG, INT, GOLD, CTL = f"{CAT}.stg", f"{CAT}.int", f"{CAT}.gold", f"{CAT}.ctl"
A = audit.start(spark, CTL, workflow="wf_sales_daily", task="s_m_stage_orders__s_m_load_sales_fact", run_id=P["run_id"])
last_extract_ts = params.as_timestamp(P["LAST_EXTRACT_DT"])

# COMMAND ----------
# ---------------------------------------------------------------- mapping m_stage_orders
# INFA: SQ_ORDERS (Source Qualifier) — SQL override, translated with oracle-sql-to-spark:
#   TO_DATE('$$LAST_EXTRACT_DT','MM/DD/YYYY HH24:MI:SS') → bound timestamp parameter
#   NVL(O.STATUS_CD,'X') <> 'DEL'                         → coalesce(...) <> 'DEL'
df_sq_orders = spark.sql(f"""
    SELECT o.order_id, o.customer_id, o.order_dt, o.amount, o.status_cd, o.cust_code
    FROM   {STG}.src_ord__orders o
    WHERE  o.order_dt > :last_extract_ts
    AND    coalesce(o.status_cd, 'X') <> 'DEL'
""", args={"last_extract_ts": last_extract_ts})
A.source("SQ_ORDERS", df_sq_orders.count())

# COMMAND ----------
# INFA: EXP_CLEAN (Expression)
#   v_STATUS      = LTRIM(RTRIM(STATUS_CD))                         (variable port)
#   o_AMOUNT      = IIF(v_STATUS='RET', -1*AMOUNT, IIF(ISNULL(AMOUNT),0,AMOUNT))
#   o_CUST_PREFIX = UPPER(SUBSTR(LTRIM(CUST_CODE),0,6))             → not connected downstream: dropped
v_status = F.ltrim(F.rtrim("status_cd"))
df_exp_clean = df_sq_orders.select(
    "order_id", "customer_id", "order_dt",
    expr.iif(v_status == "RET", -1 * F.col("amount"),
             expr.iif(F.col("amount").isNull(), F.lit(0), F.col("amount"))).cast("decimal(15,2)").alias("o_amount"),
)

# COMMAND ----------
# INFA: LKP_CUSTOMER (Lookup Procedure) — table CUSTOMERS, condition CUSTOMER_ID = in_CUSTOMER_ID,
# policy "Use Last Value" → highest row by ORDER BY of all lookup ports (CUSTOMER_ID, REGION, UPDATED_DT)
df_customers = spark.table(f"{STG}.src_crm__customers")
df_lkp_customer = transforms.lookup(
    df_exp_clean, df_customers,
    condition=[("customer_id", "=", "customer_id")],
    return_cols=["region"],
    policy="Use Last Value",
    order_by=["customer_id", "region", "updated_dt"],
)

# COMMAND ----------
# INFA: FIL_VALID (Filter) — NOT ISNULL(REGION) AND o_AMOUNT != 0   (NULL condition drops the row)
df_fil_valid = df_lkp_customer.filter(F.col("region").isNotNull() & (F.col("o_amount") != 0))

# INFA: W_ORDER_ENRICHED (Target Definition) — ELIMINATED. Casts reproduce the Oracle column types the
# rows used to round-trip through (NUMBER(15,2), VARCHAR2(10)); '' → NULL as Oracle would store it.
df_w_order_enriched = expr.oracle_empty_as_null(df_fil_valid.select(
    F.col("order_id").cast("decimal(10,0)"),
    F.col("order_dt").cast("timestamp"),
    F.col("region").cast("string"),
    F.col("o_amount").cast("decimal(15,2)").alias("amount"),
)).cache()
tgt_success_rows = df_w_order_enriched.count()
A.target("W_ORDER_ENRICHED(dataframe)", tgt_success_rows)

# COMMAND ----------
# INFA: dec_has_rows (Decision) — $s_m_stage_orders.TgtSuccessRows > 0, else s_m_load_sales_fact is skipped
if tgt_success_rows == 0:
    A.end(dbutils, message="dec_has_rows = FALSE: no enriched rows, fact load skipped")
    dbutils.notebook.exit("skipped: no rows")

# COMMAND ----------
# ---------------------------------------------------------------- mapping m_load_sales_fact
# INFA: SQ_W_ORDER_ENRICHED (Source Qualifier) — no override; reads the eliminated table → DataFrame
df_sq_w = df_w_order_enriched

# INFA: AGG_DAILY (Aggregator) — group by SALES_DT = TRUNC(ORDER_DT,'DD'), REGION
df_agg_daily = (df_sq_w
    .groupBy(expr.infa_trunc_date("order_dt", "DD").alias("sales_dt"), "region")
    .agg(F.sum("amount").cast("decimal(18,2)").alias("total_amount"),
         F.count("order_id").cast("decimal(10,0)").alias("order_cnt")))

# INFA: RTR_QUALITY (Router) — VALID: TOTAL_AMOUNT >= 0 ; DEFAULT1: everything else (incl. NULL)
groups = transforms.route(df_agg_daily, {"VALID": F.col("total_amount") >= 0}, default_group="DEFAULT1")

# COMMAND ----------
# Targets in TARGETLOADORDER: 1) F_SALES 2) ERR_SALES
# INFA: UPD_FACT (Update Strategy) DD_UPDATE + session "Data driven" + target "Update else Insert" = YES
df_upd_fact = transforms.flag_rows(groups["VALID"], transforms.DD_UPDATE)
m = io_delta.merge_data_driven(df_upd_fact, f"{GOLD}.f_sales", keys=["sales_dt", "region"],
                               run_id=A.run_id, update_else_insert=True)
A.target("F_SALES", sum(m.values()))

# INFA: ERR_SALES (Target Definition) — truncate target = YES; ORDER_CNT not connected
df_err = expr.oracle_empty_as_null(groups["DEFAULT1"].select("sales_dt", "region", "total_amount"))
A.target("ERR_SALES", io_delta.write_table(df_err, f"{GOLD}.err_sales", A.run_id, mode="overwrite"))

# COMMAND ----------
# 5. Mapping variables & audit. $$LAST_EXTRACT_DT is declared persistent (AGGFUNCTION=MAX) but never set
# with SETMAXVARIABLE in the mapping, so its value only ever comes from the .prm — no watermark update.
# (Open question #1 in the spec.)
df_w_order_enriched.unpersist()
A.end(dbutils)
