#!/usr/bin/env python3
"""Generate Databricks Asset Bundle job resources from parsed PowerCenter workflows.

Usage:
    python build_job.py output/inventory -o bundle/resources \
        [--params output/params] [--classification output/inventory/table_classification.csv] \
        [--workflow wf_x] [--unconditional-links all_success|all_done]

Per workflow it writes:
    <workflow>.job.yml        resources.jobs.<workflow> with the same DAG as the PowerCenter workflow
    <workflow>.warnings.md    everything that needs a human decision

Task layout:  init_run → ingest_* (parallel, one per STG table) → session/decision/command tasks
              (PowerCenter link graph) → publish_* (one per GOLD table, run_if NONE_FAILED)

Link translation:
    no condition                         → depends_on, run_if per --unconditional-links (see SKILL.md)
    $t.Status = SUCCEEDED                → depends_on, run_if ALL_SUCCESS
    $t.Status = FAILED                   → depends_on, run_if AT_LEAST_ONE_FAILED
    $dec.Condition = TRUE / FALSE        → depends_on {task_key: dec, outcome: "true"/"false"}
    $t.TgtSuccessRows > 0 (and similar)  → synthetic condition_task on the task value, outcome "true"
    TREAT_INPUTLINK_AS_AND = NO          → run_if AT_LEAST_ONE_SUCCESS
    anything else                        → plain dependency + warning
Worklets are flattened (inner task keys prefixed with '<worklet>__').
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path
from typing import Any

try:
    import yaml  # type: ignore
except ImportError:  # JSON is valid YAML
    yaml = None

FRAMEWORK_NB = "../notebooks/_framework"
OPS = {"=": "EQUAL_TO", "==": "EQUAL_TO", "!=": "NOT_EQUAL", "<>": "NOT_EQUAL", ">": "GREATER_THAN",
       ">=": "GREATER_THAN_OR_EQUAL", "<": "LESS_THAN", "<=": "LESS_THAN_OR_EQUAL"}
TASK_VALUE_ATTRS = {"TGTSUCCESSROWS": "tgt_success_rows", "SRCSUCCESSROWS": "src_success_rows",
                    "TGTFAILEDROWS": "rejected_rows", "SRCFAILEDROWS": "rejected_rows",
                    "STATUS": "status", "PREVTASKSTATUS": "status"}
COND_RE = re.compile(r"^\s*\$([\w]+)\.(\w+)\s*(=|==|!=|<>|>=|<=|>|<)\s*(.+?)\s*$")
VAR_COND_RE = re.compile(r"^\s*\$\$(\w+)\s*(=|==|!=|<>|>=|<=|>|<)\s*(.+?)\s*$")
GOLD_CLASSES = {"GOLD", "GOLD_INT", "GOLD_CANDIDATE"}


def key(name: str) -> str:
    return re.sub(r"[^A-Za-z0-9_-]", "_", name)[:100]


def table_key(t: str) -> str:
    return key(t.lower().replace(".", "__"))


def load_classification(path: Path | None, inv_dir: Path) -> dict[str, dict[str, str]]:
    for p in [path, inv_dir / "table_classification.csv", inv_dir / "table_classification_draft.csv"]:
        if p and p.exists():
            with p.open(newline="", encoding="utf-8") as fh:
                rows = list(csv.DictReader(fh))
            out = {}
            for r in rows:
                cls = r.get("class") or r.get("draft_class") or ""
                out[r["oracle_table"].split(".")[-1].upper()] = {**r, "class": cls}
            return out
    return {}


def parse_condition(cond: str) -> dict[str, Any]:
    if not cond:
        return {"kind": "none"}
    if re.search(r"\b(AND|OR|NOT)\b", cond, re.I) or "(" in cond:
        return {"kind": "complex", "raw": cond}
    m = COND_RE.match(cond)
    if m:
        task, attr, op, val = m.group(1), m.group(2).upper(), m.group(3), m.group(4).strip().strip("'\"")
        if attr in ("STATUS", "PREVTASKSTATUS") and op in ("=", "=="):
            return {"kind": "status", "task": task, "value": val.upper()}
        if attr == "CONDITION":
            return {"kind": "decision", "task": task, "value": val.upper() in ("TRUE", "1")}
        if attr in TASK_VALUE_ATTRS:
            return {"kind": "value", "task": task, "attr": TASK_VALUE_ATTRS[attr], "op": OPS[op], "value": val}
        return {"kind": "complex", "raw": cond}
    m = VAR_COND_RE.match(cond)
    if m:
        return {"kind": "param", "param": m.group(1), "op": OPS[m.group(2)], "value": m.group(3).strip("'\"")}
    return {"kind": "complex", "raw": cond}


def flatten(flow: dict[str, Any], folder: dict[str, Any], prefix: str = "", depth: int = 0) -> tuple[dict, list]:
    """Return (nodes, links) with worklets expanded. nodes: key -> instance dict (+ 'flow' for lookups)."""
    nodes: dict[str, dict[str, Any]] = {}
    links: list[dict[str, Any]] = []
    expanded: dict[str, tuple[list[str], list[str]]] = {}  # worklet key -> (entry nodes, exit nodes)
    for ti in flow["task_instances"]:
        if ti.get("enabled", "YES") != "YES":
            continue
        k = prefix + ti["name"]
        if ti["tasktype"] == "Worklet" and depth < 5 and ti["taskname"] in folder["worklets"]:
            inner_n, inner_l = flatten(folder["worklets"][ti["taskname"]], folder, k + "__", depth + 1)
            start = next((n for n, v in inner_n.items() if v["tasktype"] == "Start"), None)
            entries = [l["to"] for l in inner_l if l["from"] == start]
            outgoing = {l["from"] for l in inner_l}
            exits = [n for n, v in inner_n.items() if n not in outgoing and v["tasktype"] != "Start"]
            inner_l = [l for l in inner_l if l["from"] != start]
            nodes.update({n: v for n, v in inner_n.items() if n != start})
            links += inner_l
            expanded[k] = (entries, exits)
        else:
            nodes[k] = {**ti, "flow": flow["name"]}
    for lk in flow["links"]:
        f, t = prefix + lk["from"], prefix + lk["to"]
        if f not in nodes and f not in expanded or t not in nodes and t not in expanded:
            continue
        fs = expanded[f][1] if f in expanded else [f]
        ts = expanded[t][0] if t in expanded else [t]
        cond = lk["condition"]
        if f in expanded and cond:
            cond = re.sub(r"^\s*\$" + re.escape(lk["from"]) + r"\.", "$__WORKLET__.", cond)
        for a in fs:
            for b in ts:
                c = cond.replace("$__WORKLET__.", f"${a.split('__')[-1]}.") if cond else cond
                links.append({"from": a, "to": b, "condition": c})
    return nodes, links


def session_tables(folder: dict[str, Any], session: str, usage: list[dict[str, str]]) -> tuple[set, set]:
    reads, writes = set(), set()
    for u in usage:
        if u["session"] != session:
            continue
        if u["role"] in ("read", "lookup", "sql_ref"):
            reads.add(u["table"])
        elif u["role"] == "write":
            writes.add(u["table"])
    return reads, writes


def cron_from_schedule(sched: dict[str, Any] | None, tz: str = "UTC") -> dict[str, Any] | None:
    if not sched or sched.get("type") in (None, "ONDEMAND", "RUNONCE"):
        return None
    st = sched.get("start:STARTTIME", "")
    m = re.match(r"(\d{1,2}):(\d{2})", st)
    if not m:
        return None
    hh, mm = int(m.group(1)), int(m.group(2))
    kind = (sched.get("options:SCHEDULETYPE") or "DAILY").upper()
    if kind == "DAILY":
        return {"quartz_cron_expression": f"0 {mm} {hh} * * ?", "timezone_id": tz,
                "pause_status": "PAUSED"}
    return None


def build(inv: dict[str, Any], usage: list[dict[str, str]], classification: dict[str, dict[str, str]],
          params_dir: Path | None, only: str | None, uncond: str, tz: str = "UTC") -> dict[str, tuple[dict, list[str]]]:
    results = {}
    for fname, folder in inv["folders"].items():
        for wname, wf in folder["workflows"].items():
            if only and wname != only:
                continue
            warnings: list[str] = []
            nodes, links = flatten(wf, folder)
            start = next((n for n, v in nodes.items() if v["tasktype"] == "Start"), None)

            # parameters
            job_params = [{"name": "catalog", "default": "${var.catalog}"}]
            resolved_sessions: dict[str, dict[str, str]] = {}
            wf_values: dict[str, str] = {}
            if params_dir:
                jp = params_dir / "job_parameters" / f"{wname}.json"
                if jp.exists():
                    job_params += json.loads(jp.read_text())
                pj = params_dir / "params.json"
                if pj.exists():
                    res = json.loads(pj.read_text())["resolved"].get(f"{fname}.{wname}", {})
                    wf_values = {k[2:]: v["value"] for k, v in res.get("workflow", {}).items() if k.startswith("$$")}
                    for s, vals in res.get("sessions", {}).items():
                        resolved_sessions[s.split(".")[-1]] = {k[2:]: v["value"] for k, v in vals.items()
                                                               if k.startswith("$$")}
            run_id = "{{tasks.init_run.values.run_id}}"
            tasks: dict[str, dict[str, Any]] = {}
            libs = [{"whl": "../../framework/dist/*.whl"}, {"jar": "${var.ojdbc_jar}"}]

            tasks["init_run"] = {
                "task_key": "init_run", "job_cluster_key": "etl",
                "notebook_task": {"notebook_path": f"{FRAMEWORK_NB}/init_run.py", "base_parameters": {
                    "catalog": "{{job.parameters.catalog}}", "workflow": wname,
                    "params_json": json.dumps(wf_values)}},
                "libraries": libs[:1]}

            # ingest tasks
            wf_sessions = [v["taskname"] for v in nodes.values() if v["tasktype"] == "Session"]
            stg_tables, gold_writers = set(), {}
            for s in wf_sessions:
                reads, writes = session_tables(folder, s, usage)
                for t in reads:
                    cls = classification.get(t.split(".")[-1].upper(), {}).get("class", "STG")
                    if cls == "STG":
                        stg_tables.add(t)
                for t in writes:
                    cls = classification.get(t.split(".")[-1].upper(), {}).get("class", "")
                    if cls in GOLD_CLASSES:
                        gold_writers.setdefault(t, set()).add(s)
                        if cls == "GOLD_CANDIDATE":
                            warnings.append(f"`{t}` published from the DRAFT classification (GOLD_CANDIDATE) — confirm "
                                            f"it has outside consumers, or it may be a reject/audit table.")
                    elif cls in ("INT_CANDIDATE", ""):
                        warnings.append(f"`{t}` (written by `{s}`) is {cls or 'unclassified'} — finalise it in "
                                        f"table_classification.csv (medallion-layering) before generating notebooks.")
                    elif cls.startswith("INT_ELIMINATE"):
                        warnings.append(f"`{t}` is INT_ELIMINATE: merge producer `{s}` with its consumer "
                                        f"notebook and remove the dependency on this table (docs/05).")
            ingest_keys = []
            for t in sorted(stg_tables):
                k = key(f"ingest_{table_key(t)}")
                ingest_keys.append(k)
                if "." not in t:
                    warnings.append(f"Source `{t}` has no schema owner in the export — set `oracle_table` in task `{k}`.")
                tasks[k] = {
                    "task_key": k, "job_cluster_key": "etl", "depends_on": [{"task_key": "init_run"}],
                    "notebook_task": {"notebook_path": f"{FRAMEWORK_NB}/ingest_oracle_table.py", "base_parameters": {
                        "catalog": "{{job.parameters.catalog}}", "secret_scope": "${var.oracle_src_scope}",
                        "oracle_table": t, "stg_table": table_key(t), "run_id": run_id}},
                    "libraries": libs}

            # flow tasks
            incoming: dict[str, list[dict[str, Any]]] = {}
            for lk in links:
                incoming.setdefault(lk["to"], []).append(lk)
            cond_tasks: dict[str, dict[str, Any]] = {}
            for n, v in nodes.items():
                if n == start:
                    continue
                tk = key(n)
                ttype = v["tasktype"]
                t: dict[str, Any] = {"task_key": tk}
                if ttype == "Session":
                    sess = v["taskname"]
                    bp = {"catalog": "{{job.parameters.catalog}}", "run_id": run_id}
                    for pk, pv in resolved_sessions.get(sess, {}).items():
                        bp[pk] = "{{job.parameters.%s}}" % pk if wf_values.get(pk) == pv else pv
                    t.update({"job_cluster_key": "etl", "libraries": libs, "notebook_task": {
                        "notebook_path": f"../notebooks/{fname}/{wname}/{sess}.py", "base_parameters": bp}})
                elif ttype == "Decision":
                    td = folder["workflows"][wname]["tasks"].get(v["taskname"]) or \
                        next((w["tasks"][v["taskname"]] for w in folder["worklets"].values() if v["taskname"] in w["tasks"]), {})
                    raw = (td.get("attributes", {}) or {}).get("Decision Name", "")
                    pc = parse_condition(raw)
                    if pc["kind"] == "value":
                        left = "{{tasks.%s.values.%s}}" % (key(pc["task"]), pc["attr"])
                        t["condition_task"] = {"op": pc["op"], "left": left, "right": pc["value"]}
                    elif pc["kind"] == "status":
                        left = "{{tasks.%s.values.status}}" % key(pc["task"])
                        t["condition_task"] = {"op": "EQUAL_TO", "left": left, "right": pc["value"]}
                    elif pc["kind"] == "param":
                        t["condition_task"] = {"op": pc["op"], "left": "{{job.parameters.%s}}" % pc["param"],
                                               "right": pc["value"]}
                    else:
                        t["condition_task"] = {"op": "EQUAL_TO", "left": "TODO", "right": "TODO"}
                        warnings.append(f"Decision `{n}` condition not auto-translated: `{raw}`")
                    t["description"] = f"INFA Decision: {raw}"
                elif ttype == "Command":
                    td = folder["workflows"][wname]["tasks"].get(v["taskname"], {})
                    cmds = [vp.get("VALUE", "") for vp in td.get("valuepairs", [])]
                    t.update({"job_cluster_key": "etl", "notebook_task": {
                        "notebook_path": f"../notebooks/{fname}/{wname}/{v['taskname']}.py"},
                        "description": "INFA Command task: " + " ; ".join(cmds)[:900]})
                    warnings.append(f"Command task `{n}` → write `notebooks/{fname}/{wname}/{v['taskname']}.py` "
                                    f"(or replace with job notifications if it only alerts). Commands: {cmds}")
                elif ttype == "Email":
                    warnings.append(f"Email task `{n}` dropped → configure job `email_notifications`/webhooks.")
                    continue
                elif ttype == "Assignment":
                    t.update({"job_cluster_key": "etl", "notebook_task": {
                        "notebook_path": f"../notebooks/{fname}/{wname}/{v['taskname']}.py"}})
                    warnings.append(f"Assignment `{n}` → notebook that sets task values for downstream use.")
                elif ttype in ("Timer", "Event Wait", "Event Raise", "Control"):
                    warnings.append(f"{ttype} task `{n}` has no direct equivalent — use job triggers "
                                    f"(file arrival / schedule) or job/task cancellation; removed from DAG.")
                    continue
                else:
                    warnings.append(f"Unhandled task type {ttype} for `{n}`.")
                    continue

                deps: list[dict[str, Any]] = []
                run_ifs: set[str] = set()
                for lk in incoming.get(n, []):
                    frm = lk["from"]
                    if frm == start:
                        deps += [{"task_key": k} for k in ingest_keys] or [{"task_key": "init_run"}]
                        run_ifs.add("ALL_SUCCESS")
                        continue
                    if frm not in nodes or nodes[frm]["tasktype"] in ("Email", "Timer", "Event Wait", "Event Raise", "Control"):
                        continue
                    pc = parse_condition(lk["condition"])
                    if pc["kind"] == "none":
                        deps.append({"task_key": key(frm)})
                        run_ifs.add("ALL_DONE" if uncond == "all_done" else "ALL_SUCCESS")
                        if uncond != "all_done":
                            warnings.append(f"Unconditional link `{frm}` → `{n}`: PowerCenter runs `{n}` even if "
                                            f"`{frm}` fails; generated as ALL_SUCCESS. Confirm intent.")
                    elif pc["kind"] == "status":
                        deps.append({"task_key": key(frm)})
                        run_ifs.add({"SUCCEEDED": "ALL_SUCCESS", "FAILED": "AT_LEAST_ONE_FAILED"}.get(pc["value"], "ALL_DONE"))
                    elif pc["kind"] == "decision":
                        deps.append({"task_key": key(frm), "outcome": "true" if pc["value"] else "false"})
                        run_ifs.add("ALL_SUCCESS")
                    elif pc["kind"] in ("value", "param"):
                        ck = key(f"cond__{frm}__{n}")
                        left = ("{{tasks.%s.values.%s}}" % (key(pc["task"]), pc["attr"])) if pc["kind"] == "value" \
                            else "{{job.parameters.%s}}" % pc["param"]
                        cond_tasks[ck] = {"task_key": ck, "depends_on": [{"task_key": key(frm)}],
                                          "condition_task": {"op": pc["op"], "left": left, "right": pc["value"]},
                                          "description": f"INFA link condition: {lk['condition']}"}
                        deps.append({"task_key": ck, "outcome": "true"})
                        run_ifs.add("ALL_SUCCESS")
                    else:
                        deps.append({"task_key": key(frm)})
                        run_ifs.add("ALL_SUCCESS")
                        warnings.append(f"Link `{frm}` → `{n}` condition not auto-translated: `{lk['condition']}`")
                if not deps:
                    deps = [{"task_key": k} for k in ingest_keys] or [{"task_key": "init_run"}]
                if v.get("treat_inputlink_as_and", "YES") == "NO" and len(deps) > 1:
                    run_ifs = {"AT_LEAST_ONE_SUCCESS"}
                if len(run_ifs) > 1:
                    warnings.append(f"Task `{n}` mixes link conditions {sorted(run_ifs)}; Databricks has one run_if per "
                                    f"task — review (split into separate tasks if needed).")
                t["depends_on"] = deps
                ri = sorted(run_ifs)[0] if run_ifs else "ALL_SUCCESS"
                if ri != "ALL_SUCCESS" and "condition_task" not in t:
                    t["run_if"] = ri
                tasks[tk] = t
            tasks.update(cond_tasks)

            # publish tasks
            for tbl, writers in sorted(gold_writers.items()):
                k = key(f"publish_{table_key(tbl)}")
                schema_tbl = tbl.split(".")
                strategy = classification.get(schema_tbl[-1].upper(), {}).get("publish_strategy") or "stage_swap"
                tasks[k] = {
                    "task_key": k, "job_cluster_key": "etl", "run_if": "NONE_FAILED", "libraries": libs,
                    "depends_on": [{"task_key": key(w)} for w in sorted(writers) if key(w) in tasks],
                    "notebook_task": {"notebook_path": f"{FRAMEWORK_NB}/publish_oracle_table.py", "base_parameters": {
                        "catalog": "{{job.parameters.catalog}}", "secret_scope": "${var.oracle_tgt_scope}",
                        "gold_table": schema_tbl[-1].lower(), "oracle_schema": "${var.oracle_publish_schema}",
                        "oracle_table": schema_tbl[-1].upper(), "strategy": strategy,
                        "publish_enabled": "${var.publish_enabled}"}}}

            job: dict[str, Any] = {
                "name": f"{wname}",
                "description": f"Migrated from PowerCenter {fname}/{wname}. {wf.get('description', '')}".strip(),
                "tags": {"source": "informatica_powercenter", "folder": fname},
                "max_concurrent_runs": 1,
                "parameters": job_params,
                "job_clusters": [{"job_cluster_key": "etl", "new_cluster": {
                    "spark_version": "${var.spark_version}", "node_type_id": "${var.node_type_id}",
                    "num_workers": "${var.num_workers}", "data_security_mode": "SINGLE_USER",
                    "spark_conf": {"spark.sql.session.timeZone": "UTC"}}}],
                "tasks": list(tasks.values()),
            }
            sched = cron_from_schedule(wf.get("schedule"), tz)
            if sched:
                job["schedule"] = sched
                warnings.append(f"Schedule copied from PowerCenter ({sched['quartz_cron_expression']}) as PAUSED; "
                                f"PowerCenter times are local to the Integration Service host — check time zone `{sched['timezone_id']}` (--timezone).")
            results[wname] = ({"resources": {"jobs": {key(wname): job}}}, warnings)
    return results


def dump(obj: Any) -> str:
    if yaml:
        class NoAliasDumper(yaml.SafeDumper):
            def ignore_aliases(self, data):  # noqa: D401 - no YAML anchors in bundle files
                return True
        return yaml.dump(obj, Dumper=NoAliasDumper, sort_keys=False, width=120, allow_unicode=True)
    return json.dumps(obj, indent=2)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inventory", help="directory produced by parse_powercenter.py")
    ap.add_argument("-o", "--out", default="bundle/resources")
    ap.add_argument("--params", help="directory produced by parse_prm.py")
    ap.add_argument("--classification", help="table_classification.csv (defaults to the inventory's)")
    ap.add_argument("--workflow", help="only this workflow")
    ap.add_argument("--unconditional-links", choices=["all_success", "all_done"], default="all_success")
    ap.add_argument("--timezone", default="UTC", help="IANA time zone of the PowerCenter scheduler, e.g. Asia/Kolkata")
    args = ap.parse_args(argv)

    inv_dir = Path(args.inventory)
    inv = json.loads((inv_dir / "inventory.json").read_text())
    with (inv_dir / "table_usage.csv").open(newline="", encoding="utf-8") as fh:
        usage = list(csv.DictReader(fh))
    classification = load_classification(Path(args.classification) if args.classification else None, inv_dir)
    results = build(inv, usage, classification, Path(args.params) if args.params else None,
                    args.workflow, args.unconditional_links, args.timezone)
    out = Path(args.out)
    out.mkdir(parents=True, exist_ok=True)
    for wname, (doc, warns) in results.items():
        (out / f"{wname}.job.yml").write_text(
            f"# Generated by build_job.py from PowerCenter workflow {wname}. Review {wname}.warnings.md.\n" + dump(doc))
        (out / f"{wname}.warnings.md").write_text(
            f"# Review items — {wname}\n\n" + ("\n".join(f"- [ ] {w}" for w in dict.fromkeys(warns)) or "None") + "\n")
        print(f"{wname}: {len(doc['resources']['jobs'][key(wname)]['tasks'])} tasks, {len(set(warns))} warnings")
    if not results:
        print("No workflows found", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
