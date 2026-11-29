import csv
import json
from pathlib import Path

import build_job
import classify_tables
import parse_powercenter
import parse_prm

ROOT = Path(__file__).resolve().parents[1]
XML = ROOT / "samples" / "wf_sales_daily.xml"
PRM = ROOT / "samples" / "wf_sales_daily.prm"


def _rows(p: Path):
    with p.open(newline="") as fh:
        return list(csv.DictReader(fh))


def test_inventory(tmp_path):
    assert parse_powercenter.main([str(XML), "-o", str(tmp_path)]) == 0
    inv = json.loads((tmp_path / "inventory.json").read_text())
    f = inv["folders"]["SALES_DW"]
    assert set(f["mappings"]) == {"m_stage_orders", "m_load_sales_fact"}
    m = json.loads((tmp_path / "mappings" / "m_stage_orders.json").read_text())
    order = m["topo_order"]
    assert order.index("SQ_ORDERS") < order.index("EXP_CLEAN") < order.index("LKP_CUSTOMER") < order.index("FIL_VALID")
    usage = _rows(tmp_path / "table_usage.csv")
    assert {"table": "DWH.W_ORDER_ENRICHED", "role": "write"}.items() <= next(
        u for u in usage if u["table"] == "DWH.W_ORDER_ENRICHED" and u["role"] == "write").items()
    assert any(u["table"] == "SRC_CRM.CUSTOMERS" and u["role"] == "lookup" for u in usage)
    flags = next(r for r in _rows(tmp_path / "mappings.csv") if r["mapping"] == "m_stage_orders")["flags"]
    assert "SQL override" in flags and "Use Last Value" in flags


def test_sql_tables():
    sql = "SELECT a.x FROM SCH.A a, SCH.B b LEFT JOIN C c ON c.id=a.id WHERE a.id IN (SELECT id FROM SCH.D)"
    assert parse_powercenter.sql_tables(sql) == ["SCH.A", "SCH.B", "C", "SCH.D"]


def test_prm_precedence(tmp_path):
    assert parse_prm.main([str(PRM), "-o", str(tmp_path)]) == 0
    res = json.loads((tmp_path / "params.json").read_text())["resolved"]["SALES_DW.wf_sales_daily"]
    assert res["workflow"]["$$LAST_EXTRACT_DT"]["value"] == "01/01/2026 00:00:00"
    assert res["sessions"]["s_m_stage_orders"]["$$LAST_EXTRACT_DT"]["value"] == "11/28/2026 00:00:00"
    assert res["sessions"]["s_m_load_sales_fact"]["$DBConnection_Tgt"]["value"] == "ORA_DWH_DEV_BATCH"
    assert parse_prm.parse_scope("F.WF:w.WT:k.ST:s")["level"] == "wf_worklet_session"


def test_classification_and_job(tmp_path):
    inv, prm = tmp_path / "inv", tmp_path / "prm"
    parse_powercenter.main([str(XML), "-o", str(inv)])
    parse_prm.main([str(PRM), "-o", str(prm)])
    consumers = tmp_path / "c.csv"
    consumers.write_text("oracle_table,consumer,evidence\nDWH.F_SALES,V_SALES,dependency\n")
    classify_tables.main([str(inv), "--consumers", str(consumers)])
    cls = {r["oracle_table"]: r["class"] for r in _rows(inv / "table_classification.csv")}
    assert cls["DWH.W_ORDER_ENRICHED"] == "INT_ELIMINATE"
    assert cls["DWH.F_SALES"] == "GOLD" and cls["SRC_ORD.ORDERS"] == "STG"

    out = tmp_path / "res"
    assert build_job.main([str(inv), "--params", str(prm), "-o", str(out)]) == 0
    import yaml
    job = yaml.safe_load((out / "wf_sales_daily.job.yml").read_text())["resources"]["jobs"]["wf_sales_daily"]
    tasks = {t["task_key"]: t for t in job["tasks"]}
    assert tasks["dec_has_rows"]["condition_task"]["op"] == "GREATER_THAN"
    assert tasks["s_m_load_sales_fact"]["depends_on"] == [{"task_key": "dec_has_rows", "outcome": "true"}]
    assert tasks["cmd_notify_failure"]["run_if"] == "AT_LEAST_ONE_FAILED"
    assert {d["task_key"] for d in tasks["s_m_stage_orders"]["depends_on"]} == {
        "ingest_src_ord__orders", "ingest_src_crm__customers"}
    assert tasks["s_m_stage_orders"]["notebook_task"]["base_parameters"]["LAST_EXTRACT_DT"] == "11/28/2026 00:00:00"
    assert "publish_dwh__f_sales" in tasks and tasks["publish_dwh__f_sales"]["run_if"] == "NONE_FAILED"
    assert "INT_ELIMINATE" in (out / "wf_sales_daily.warnings.md").read_text()


def test_condition_parser():
    p = build_job.parse_condition
    assert p("$s1.Status = SUCCEEDED") == {"kind": "status", "task": "s1", "value": "SUCCEEDED"}
    assert p("$s1.TgtSuccessRows > 0")["attr"] == "tgt_success_rows"
    assert p("$$RUN_MODE = 'FULL'")["kind"] == "param"
    assert p("$s1.Status = SUCCEEDED AND $s2.Status = SUCCEEDED")["kind"] == "complex"
