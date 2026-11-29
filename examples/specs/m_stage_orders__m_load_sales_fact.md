# Mapping spec — m_stage_orders + m_load_sales_fact (merged)

| | |
|---|---|
| Folder / workflow / sessions | SALES_DW / wf_sales_daily / s_m_stage_orders, s_m_load_sales_fact |
| Source XML | `samples/wf_sales_daily.xml` |
| Complexity | 10.6 (Low) + 13.8 (Low) |
| Notebook | `examples/notebooks/SALES_DW/wf_sales_daily/s_m_stage_orders__s_m_load_sales_fact.py` |

## 1. Purpose
Stage new orders since the last extract date, enrich them with the customer's region, and maintain a daily region sales fact; negative daily totals go to an error table.

## 2. Parameters
| Informatica | Resolved value (dev) | Databricks | Notes |
|---|---|---|---|
| `$$LAST_EXTRACT_DT` | `11/28/2026 00:00:00` (session scope overrides Global) | widget `LAST_EXTRACT_DT`, base_parameter on the task | Bound as a timestamp parameter in Spark SQL, not string-concatenated |
| `$DBConnection_Src` | `ORA_SRC_DEV` | secret scope `${var.oracle_src_scope}` used by ingest tasks only | |
| `$DBConnection_Tgt` | `ORA_DWH_DEV` / `ORA_DWH_DEV_BATCH` (load session) | secret scope `${var.oracle_tgt_scope}` used by publish tasks only | Two Oracle connections collapse into one publish scope — confirm |

## 3. Sources
| SQ instance | Oracle object(s) | Class | Databricks table | Override SQL? |
|---|---|---|---|---|
| SQ_ORDERS | SRC_ORD.ORDERS | STG | `stg.src_ord__orders` | Yes — incremental on ORDER_DT, excludes `DEL` |
| (lookup) LKP_CUSTOMER | SRC_CRM.CUSTOMERS | STG | `stg.src_crm__customers` | No |
| SQ_W_ORDER_ENRICHED | DWH.W_ORDER_ENRICHED | INT_ELIMINATE | DataFrame `df_w_order_enriched` | No |

## 4. Transformations
| # | Instance | Type | Databricks | Behaviour preserved |
|---|---|---|---|---|
| 1 | SQ_ORDERS | Source Qualifier | `spark.sql` on stg with bound parameter | `NVL` → `coalesce`; `TO_DATE` default format |
| 2 | EXP_CLEAN | Expression | `select` with `expr.iif` | Variable port inlined; unconnected `o_CUST_PREFIX` dropped |
| 3 | LKP_CUSTOMER | Lookup (connected, cached) | `transforms.lookup(..., "Use Last Value", order_by=[all lookup ports])` | No match → NULL region (then filtered) |
| 4 | FIL_VALID | Filter | `filter` | NULL condition drops row |
| 5 | W_ORDER_ENRICHED | Target → eliminated | DataFrame with Oracle column casts | NUMBER(15,2) rounding and ''→NULL that the Oracle round-trip used to apply |
| 6 | dec_has_rows | Decision | `if count == 0: exit` | Fact untouched when no rows |
| 7 | AGG_DAILY | Aggregator | `groupBy(trunc(order_dt,'day'), region)` | `COUNT(col)` counts non-NULL only |
| 8 | RTR_QUALITY | Router | `transforms.route` | DEFAULT1 includes NULL totals |
| 9 | UPD_FACT | Update Strategy | `merge_data_driven(update_else_insert=True)` | Session *Update else Insert* |

## 5. Targets
| Target | Order | Session options | Class | Databricks | Write |
|---|---|---|---|---|---|
| F_SALES | 1 | Data driven, Update else Insert, no truncate | GOLD | `gold.f_sales` | MERGE on (sales_dt, region); published `stage_swap` |
| ERR_SALES | 2 | Truncate | GOLD (CONFIRM) | `gold.err_sales` | overwrite |

## 6. Intermediate tables
`DWH.W_ORDER_ENRICHED` — single producer, single consumer, same workflow, truncated every run, no outside consumers found → **INT_ELIMINATE**. Producer and consumer merged into one notebook; the decision task between them became an in-notebook guard. Job now has one task in place of `s_m_stage_orders` → `dec_has_rows` → `s_m_load_sales_fact`; `cmd_notify_failure` depends on the merged task with `run_if: AT_LEAST_ONE_FAILED`.

## 7. Mapping variables
| Variable | Aggregation | Initial | Persisted? |
|---|---|---|---|
| `$$LAST_EXTRACT_DT` | MAX | `01/01/1900 00:00:00` | No — mapping never calls `SETMAXVARIABLE`; value always from .prm |

## 8. Reconciliation
F_SALES: keys `SALES_DT, REGION`; L3 sums on `TOTAL_AMOUNT`, `ORDER_CNT`, tolerance 0. ERR_SALES: L1, L2 only.

## 9. Open questions
- [ ] `$$LAST_EXTRACT_DT` is declared persistent but never set — is the .prm regenerated daily by a script? If so, replace with `ctl.watermark` + `SETMAXVARIABLE`-equivalent on `max(order_dt)`.
- [ ] Ingest copies all of `SRC_ORD.ORDERS` every run; pass `predicate = ORDER_DT > <watermark>` to the ingest task (or move to CDC) once volumes are known.
- [ ] Is `ERR_SALES` read by anyone? If not, make it `int.err_sales` and drop the publish task.
- [ ] `STATUS_CD` is `CHAR(3)`: `'DEL'` fills the width so no padding issue; `'RET'` comparison already trims.
