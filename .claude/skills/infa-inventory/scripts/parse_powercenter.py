#!/usr/bin/env python3
"""Parse Informatica PowerCenter repository XML exports into a migration inventory.

Usage:
    python parse_powercenter.py <xml file or directory> [...] -o output/inventory

Outputs (in -o):
    inventory.json                full structured model (folders, mappings, sessions, workflows, ...)
    mappings/<mapping>.json       one file per mapping incl. topological order and field lineage
    workflows/<workflow>.mmd      Mermaid graph of each workflow / worklet
    mappings.csv                  mapping-level summary with complexity score and flags
    transformations.csv           one row per transformation instance
    sessions.csv, workflows.csv, workflow_links.csv
    table_usage.csv               session x table x role (read / write / lookup / sql_ref / pre_sql / post_sql)
    table_classification_draft.csv  first-pass STG / INT_CANDIDATE / GOLD_CANDIDATE (refine with medallion-layering)
    functions.csv                 Informatica functions used in expressions (drives shim coverage)

Standard library only. Element and attribute names follow the powrmart.dtd used by PowerCenter 9.x/10.x.
"""
from __future__ import annotations

import argparse
import collections
import csv
import json
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

# ----------------------------------------------------------------------------- weights
WEIGHTS = {
    "Source Qualifier": 1, "Application Source Qualifier": 2, "Expression": 1, "Filter": 1,
    "Lookup Procedure": 3, "Joiner": 3, "Aggregator": 3, "Router": 3, "Sorter": 1, "Rank": 3,
    "Union Transformation": 2, "Custom Transformation": 8, "Update Strategy": 4, "Sequence": 2,
    "Normalizer": 4, "Mapplet": 5, "Stored Procedure": 8, "Java": 8, "SQL": 6, "Transaction Control": 4,
    "XML Parser": 6, "XML Generator": 6, "Source Definition": 0, "Target Definition": 1,
    "Input Transformation": 0, "Output Transformation": 0,
}
HARD_TYPES = {"Stored Procedure", "Java", "Custom Transformation", "SQL", "XML Parser", "XML Generator",
              "External Procedure", "Transaction Control", "Normalizer"}
SQL_ATTRS = ("Sql Query", "User Defined Join", "Source Filter", "Lookup Sql Override", "Pre SQL", "Post SQL",
             "Lookup Source Filter")
FUNC_RE = re.compile(r"(?<![\w$:.])([A-Z_][A-Z0-9_]*)\s*\(", re.I)
LKP_CALL_RE = re.compile(r":LKP\.([A-Za-z0-9_]+)\s*\(", re.I)
SQL_KEYWORDS = {"SELECT", "WHERE", "AND", "OR", "ON", "IN", "EXISTS", "NOT", "AS", "CASE", "WHEN", "THEN",
                "ELSE", "END", "DUAL", "LATERAL", "TABLE", "UNNEST"}


def attrs(el: ET.Element) -> dict[str, str]:
    return {k: v for k, v in el.attrib.items()}


def table_attrs(el: ET.Element) -> dict[str, str]:
    """<TABLEATTRIBUTE NAME= VALUE=> and <ATTRIBUTE NAME= VALUE=> children → dict."""
    out = {}
    for child in el:
        if child.tag in ("TABLEATTRIBUTE", "ATTRIBUTE"):
            out[child.get("NAME", "")] = child.get("VALUE", "")
    return out


# ----------------------------------------------------------------------------- SQL table refs
def sql_tables(sql: str) -> list[str]:
    """Best-effort list of table names referenced after FROM / JOIN / INTO / UPDATE / TABLE in SQL text.
    Handles comma-separated FROM lists and simple subqueries; not a full SQL parser."""
    if not sql:
        return []
    s = re.sub(r"--[^\n]*", " ", sql)
    s = re.sub(r"/\*.*?\*/", " ", s, flags=re.S)
    s = re.sub(r"'(?:''|[^'])*'", "''", s)  # drop string literals
    found: list[str] = []
    for m in re.finditer(r"\b(FROM|JOIN|INTO|UPDATE|TRUNCATE\s+TABLE|DELETE\s+FROM|MERGE\s+INTO|USING)\b\s+(.*?)"
                         r"(?=\bWHERE\b|\bGROUP\b|\bORDER\b|\bHAVING\b|\bUNION\b|\bMINUS\b|\bINTERSECT\b|\bON\b|"
                         r"\bJOIN\b|\bINNER\b|\bLEFT\b|\bRIGHT\b|\bFULL\b|\bCROSS\b|\bSET\b|\bVALUES\b|\bCONNECT\b|"
                         r"\bSTART\b|\bWHEN\b|\)|;|$)", s, flags=re.I | re.S):
        kw, body = m.group(1).upper(), m.group(2)
        parts = body.split(",") if kw == "FROM" else [body]
        for p in parts:
            tok = p.strip().split()
            if not tok:
                continue
            name = tok[0].strip('"').rstrip(",")
            if name.startswith("(") or name.upper() in SQL_KEYWORDS or not re.match(r"^[A-Za-z_$#][\w$#.\"@]*$", name):
                continue
            if name.startswith("$$"):
                continue
            found.append(name.replace('"', "").upper())
    return list(dict.fromkeys(found))


# ----------------------------------------------------------------------------- model parsing
def parse_transformation(el: ET.Element) -> dict[str, Any]:
    ports = []
    for f in el.findall("TRANSFORMFIELD"):
        a = attrs(f)
        ports.append({
            "name": a.get("NAME"), "datatype": a.get("DATATYPE"), "porttype": a.get("PORTTYPE"),
            "precision": a.get("PRECISION"), "scale": a.get("SCALE"),
            "expression": a.get("EXPRESSION", ""), "expressiontype": a.get("EXPRESSIONTYPE", ""),
            "default": a.get("DEFAULTVALUE", ""), "group": a.get("GROUP", ""), "ref_field": a.get("REF_FIELD", ""),
        })
    groups = [attrs(g) for g in el.findall("GROUP")]
    return {
        "name": el.get("NAME"), "type": el.get("TYPE"), "reusable": el.get("REUSABLE", "NO"),
        "description": el.get("DESCRIPTION", ""), "ports": ports, "groups": groups,
        "attributes": table_attrs(el),
    }


def parse_mapping_like(el: ET.Element, folder_reusables: dict[str, dict]) -> dict[str, Any]:
    local = {t.get("NAME"): parse_transformation(t) for t in el.findall("TRANSFORMATION")}
    instances = []
    for i in el.findall("INSTANCE"):
        a = attrs(i)
        tname = a.get("TRANSFORMATION_NAME")
        inst = {
            "name": a.get("NAME"), "kind": a.get("TYPE"), "transformation_name": tname,
            "transformation_type": a.get("TRANSFORMATION_TYPE"), "dbdname": a.get("DBDNAME", ""),
            "reusable": a.get("REUSABLE", "NO"),
            "associated_sources": [s.get("NAME") for s in i.findall("ASSOCIATED_SOURCE_INSTANCE")],
        }
        if a.get("TYPE") == "TRANSFORMATION":
            t = local.get(tname) or folder_reusables.get(tname)
            inst["definition"] = t  # may be None for mapplets / shortcuts resolved elsewhere
        instances.append(inst)
    connectors = [{
        "from_instance": c.get("FROMINSTANCE"), "from_field": c.get("FROMFIELD"),
        "from_type": c.get("FROMINSTANCETYPE"), "to_instance": c.get("TOINSTANCE"),
        "to_field": c.get("TOFIELD"), "to_type": c.get("TOINSTANCETYPE"),
    } for c in el.findall("CONNECTOR")]
    tlo = sorted(((int(t.get("ORDER", "0")), t.get("TARGETINSTANCE")) for t in el.findall("TARGETLOADORDER")))
    variables = [attrs(v) for v in el.findall("MAPPINGVARIABLE")]
    return {
        "name": el.get("NAME"), "description": el.get("DESCRIPTION", ""), "is_valid": el.get("ISVALID", ""),
        "instances": instances, "connectors": connectors,
        "target_load_order": [n for _, n in tlo], "variables": variables,
        "topo_order": topo_sort([i["name"] for i in instances], connectors),
    }


def topo_sort(nodes: list[str], connectors: list[dict]) -> list[str]:
    edges = {(c["from_instance"], c["to_instance"]) for c in connectors if c["from_instance"] != c["to_instance"]}
    indeg = {n: 0 for n in nodes}
    succ: dict[str, list[str]] = collections.defaultdict(list)
    for a, b in edges:
        if a in indeg and b in indeg:
            succ[a].append(b)
            indeg[b] += 1
    queue = [n for n in nodes if indeg[n] == 0]
    out = []
    while queue:
        n = queue.pop(0)
        out.append(n)
        for m in succ[n]:
            indeg[m] -= 1
            if indeg[m] == 0:
                queue.append(m)
    out += [n for n in nodes if n not in out]  # cycles (shouldn't happen) appended in file order
    return out


def parse_session(el: ET.Element, folder: str, workflow: str | None) -> dict[str, Any]:
    overrides: dict[str, dict[str, str]] = {}
    for st in el.findall("SESSTRANSFORMATIONINST"):
        inst = st.get("SINSTANCENAME")
        d = table_attrs(st)
        d["_partition_type"] = st.get("PARTITIONTYPE", "")
        overrides[inst] = d
    connections: dict[str, dict[str, str]] = {}
    for ext in el.findall("SESSIONEXTENSION"):
        inst = ext.get("SINSTANCENAME")
        ref = ext.find("CONNECTIONREFERENCE")
        entry = {"extension": ext.get("NAME", ""), "type": ext.get("TYPE", "")}
        if ref is not None:
            entry["connection"] = ref.get("CONNECTIONNAME") or ""
            entry["variable"] = ref.get("VARIABLE") or ""
        entry.update({f"ext:{k}": v for k, v in table_attrs(ext).items()})
        connections.setdefault(inst, {}).update(entry)
    return {
        "folder": folder, "name": el.get("NAME"), "mapping": el.get("MAPPINGNAME"),
        "reusable": el.get("REUSABLE", "NO"), "workflow": workflow,
        "attributes": table_attrs(el), "instance_overrides": overrides, "connections": connections,
    }


def parse_flow(el: ET.Element, folder: str, kind: str) -> dict[str, Any]:
    tasks = {}
    for t in el.findall("TASK"):
        tasks[t.get("NAME")] = {
            "name": t.get("NAME"), "type": t.get("TYPE"), "attributes": table_attrs(t),
            "valuepairs": [attrs(v) for v in t.findall("VALUEPAIR")],
        }
    instances = [{
        "name": ti.get("NAME"), "taskname": ti.get("TASKNAME"), "tasktype": ti.get("TASKTYPE"),
        "enabled": ti.get("ISENABLED", "YES"), "treat_inputlink_as_and": ti.get("TREAT_INPUTLINK_AS_AND", "YES"),
        "fail_parent_if_fails": ti.get("FAIL_PARENT_IF_INSTANCE_FAILS", "NO"),
        "reusable": ti.get("REUSABLE", "NO"),
    } for ti in el.findall("TASKINSTANCE")]
    links = [{"from": l.get("FROMTASK"), "to": l.get("TOTASK"), "condition": (l.get("CONDITION") or "").strip()}
             for l in el.findall("WORKFLOWLINK")]
    sched = el.find("SCHEDULER")
    schedule = None
    if sched is not None:
        info = sched.find("SCHEDULEINFO")
        schedule = {"scheduler": sched.get("NAME")}
        if info is not None:
            schedule["type"] = info.get("SCHEDULETYPE")
            so, st = info.find("SCHEDULEOPTIONS"), info.find("STARTOPTIONS")
            if so is not None:
                schedule.update({f"options:{k}": v for k, v in so.attrib.items()})
            if st is not None:
                schedule.update({f"start:{k}": v for k, v in st.attrib.items()})
    return {
        "folder": folder, "name": el.get("NAME"), "kind": kind, "description": el.get("DESCRIPTION", ""),
        "attributes": table_attrs(el), "tasks": tasks, "task_instances": instances, "links": links,
        "variables": [attrs(v) for v in el.findall("WORKFLOWVARIABLE")], "schedule": schedule,
        "sessions": [s.get("NAME") for s in el.findall("SESSION")],
    }


def parse_file(path: Path, inv: dict[str, Any]) -> None:
    tree = ET.parse(path)
    root = tree.getroot()
    for folder_el in root.iter("FOLDER"):
        fname = folder_el.get("NAME")
        f = inv["folders"].setdefault(fname, {
            "sources": {}, "targets": {}, "reusable_transformations": {}, "mapplets": {}, "mappings": {},
            "sessions": {}, "workflows": {}, "worklets": {}, "shortcuts": [], "files": [],
        })
        f["files"].append(str(path))
        for s in folder_el.findall("SOURCE"):
            f["sources"][s.get("NAME")] = {
                "name": s.get("NAME"), "owner": s.get("OWNERNAME", ""), "dbd": s.get("DBDNAME", ""),
                "dbtype": s.get("DATABASETYPE", ""),
                "fields": [{"name": x.get("NAME"), "datatype": x.get("DATATYPE"), "precision": x.get("PRECISION"),
                            "scale": x.get("SCALE"), "nullable": x.get("NULLABLE"), "key": x.get("KEYTYPE")}
                           for x in s.findall("SOURCEFIELD")],
                "flatfile": attrs(s.find("FLATFILE")) if s.find("FLATFILE") is not None else None,
            }
        for t in folder_el.findall("TARGET"):
            f["targets"][t.get("NAME")] = {
                "name": t.get("NAME"), "dbtype": t.get("DATABASETYPE", ""),
                "fields": [{"name": x.get("NAME"), "datatype": x.get("DATATYPE"), "precision": x.get("PRECISION"),
                            "scale": x.get("SCALE"), "nullable": x.get("NULLABLE"), "key": x.get("KEYTYPE")}
                           for x in t.findall("TARGETFIELD")],
            }
        for t in folder_el.findall("TRANSFORMATION"):  # folder-level reusable transformations
            f["reusable_transformations"][t.get("NAME")] = parse_transformation(t)
        for sc in folder_el.findall("SHORTCUT"):
            f["shortcuts"].append(attrs(sc))
        for mp in folder_el.findall("MAPPLET"):
            f["mapplets"][mp.get("NAME")] = parse_mapping_like(mp, f["reusable_transformations"])
        for m in folder_el.findall("MAPPING"):
            f["mappings"][m.get("NAME")] = parse_mapping_like(m, f["reusable_transformations"])
        for s in folder_el.findall("SESSION"):  # reusable sessions
            f["sessions"][s.get("NAME")] = parse_session(s, fname, None)
        for wk in folder_el.findall("WORKLET"):
            f["worklets"][wk.get("NAME")] = parse_flow(wk, fname, "worklet")
            for s in wk.findall("SESSION"):
                f["sessions"][s.get("NAME")] = parse_session(s, fname, wk.get("NAME"))
        for wf in folder_el.findall("WORKFLOW"):
            f["workflows"][wf.get("NAME")] = parse_flow(wf, fname, "workflow")
            for s in wf.findall("SESSION"):
                f["sessions"][s.get("NAME")] = parse_session(s, fname, wf.get("NAME"))
            for wk in wf.findall("WORKLET"):  # non-reusable worklets inside a workflow
                f["worklets"][wk.get("NAME")] = parse_flow(wk, fname, "worklet")
                for s in wk.findall("SESSION"):
                    f["sessions"][s.get("NAME")] = parse_session(s, fname, wk.get("NAME"))


# ----------------------------------------------------------------------------- analysis
def mapping_analysis(m: dict[str, Any]) -> dict[str, Any]:
    score, flags = 0.0, []
    funcs: collections.Counter[str] = collections.Counter()
    type_counts: collections.Counter[str] = collections.Counter()
    incoming = {c["to_instance"] for c in m["connectors"]}
    for inst in m["instances"]:
        ttype = inst["transformation_type"]
        type_counts[ttype] += 1
        score += WEIGHTS.get(ttype, 3)
        d = inst.get("definition") or {}
        a = d.get("attributes", {})
        if ttype in HARD_TYPES:
            flags.append(f"{inst['name']}: {ttype} needs manual design")
        if ttype == "Source Qualifier" and (a.get("Sql Query") or a.get("User Defined Join")):
            score += 3
            flags.append(f"{inst['name']}: SQL override")
        if ttype == "Lookup Procedure":
            if a.get("Lookup Sql Override"):
                score += 2
            if inst["name"] not in incoming:
                score += 2
                flags.append(f"{inst['name']}: unconnected lookup")
            pol = a.get("Lookup policy on multiple match", "")
            if pol and pol != "Use Any Value":
                flags.append(f"{inst['name']}: multiple-match policy '{pol}'")
        if ttype == "Mapplet":
            flags.append(f"{inst['name']}: mapplet {inst['transformation_name']}")
        for p in d.get("ports", []):
            e = p.get("expression") or ""
            if e and e != p.get("name"):
                score += 0.2
                for fn in FUNC_RE.findall(e):
                    funcs[fn.upper()] += 1
                for lk in LKP_CALL_RE.findall(e):
                    flags.append(f"{inst['name']}.{p['name']}: calls :LKP.{lk}")
                if re.search(r"\b(ABORT|ERROR)\s*\(", e, re.I):
                    flags.append(f"{inst['name']}.{p['name']}: ABORT/ERROR semantics")
                if re.search(r"\bSET(MAX|MIN|COUNT)?VARIABLE\s*\(", e, re.I):
                    flags.append(f"{inst['name']}.{p['name']}: sets mapping variable")
            if p.get("default", "").upper().startswith("ERROR("):
                pass  # Informatica's generated default for output ports; not a flag
        for k in ("Filter Condition", "Join Condition", "Update Strategy Expression", "Lookup condition"):
            for fn in FUNC_RE.findall(a.get(k, "") or ""):
                funcs[fn.upper()] += 1
        for g in d.get("groups", []):
            for fn in FUNC_RE.findall(g.get("EXPRESSION", "") or ""):
                funcs[fn.upper()] += 1
    if any(v.get("ISPARAM") == "NO" for v in m["variables"]):
        flags.append("persistent mapping variable(s): " + ", ".join(v["NAME"] for v in m["variables"] if v.get("ISPARAM") == "NO"))
    band = "Low" if score < 15 else "Medium" if score <= 40 else "High"
    return {"score": round(score, 1), "band": band, "flags": flags, "functions": dict(funcs),
            "type_counts": dict(type_counts)}


def qualify(name: str, owner: str = "") -> str:
    name = (name or "").upper()
    if "." in name or not owner:
        return name
    return f"{owner.upper()}.{name}"


def table_usage(folder: str, f: dict[str, Any], sess: dict[str, Any], workflows: list[str]) -> list[dict]:
    m = f["mappings"].get(sess["mapping"])
    if not m:
        return []
    rows = []
    ov = sess["instance_overrides"]

    def add(role: str, inst: str, table: str, via: str) -> None:
        for wf in workflows or [""]:
            rows.append({"folder": folder, "workflow": wf, "session": sess["name"], "mapping": m["name"],
                         "instance": inst, "role": role, "table": table, "via": via})

    for inst in m["instances"]:
        name, ttype = inst["name"], inst["transformation_type"]
        o = ov.get(name, {})
        d = inst.get("definition") or {}
        a = {**d.get("attributes", {}), **{k: v for k, v in o.items() if v}}
        if inst["kind"] == "SOURCE":
            src = f["sources"].get(inst["transformation_name"], {})
            owner = o.get("Owner Name") or src.get("owner", "")
            # owner can also be overridden on the SQ that reads this source
            for sq in m["instances"]:
                if name in sq.get("associated_sources", []) and ov.get(sq["name"], {}).get("Owner Name"):
                    owner = ov[sq["name"]]["Owner Name"]
            tbl = o.get("Source Table Name") or inst["transformation_name"]
            kind = "file" if src.get("flatfile") else "read"
            add(kind, name, qualify(tbl, owner), "source_definition")
        elif inst["kind"] == "TARGET":
            prefix = o.get("Table Name Prefix", "")
            tbl = o.get("Target Table Name") or inst["transformation_name"]
            add("write", name, qualify(tbl, prefix), "target_definition")
        if ttype == "Source Qualifier":
            for t in sql_tables(a.get("Sql Query", "")):
                add("sql_ref", name, t, "sq_override")
        if ttype == "Lookup Procedure":
            if a.get("Lookup Sql Override"):
                for t in sql_tables(a["Lookup Sql Override"]):
                    add("lookup", name, t, "lookup_override")
            elif a.get("Lookup table name"):
                lt = a["Lookup table name"].upper()
                # unqualified lookup tables: borrow the owner of a same-named source definition if one exists
                owner = next((s["owner"] for s in f["sources"].values() if s["name"].upper() == lt), "")
                add("lookup", name, qualify(lt, o.get("Owner Name", "") or owner), "lookup_table")
        for attr, role in (("Pre SQL", "pre_sql"), ("Post SQL", "post_sql")):
            for t in sql_tables(a.get(attr, "")):
                add(role, name, t, attr.lower().replace(" ", "_"))
    return rows


def short(name: str) -> str:
    return name.split(".")[-1].upper()


def draft_classification(usage: list[dict]) -> list[dict]:
    by_table: dict[str, dict[str, set]] = collections.defaultdict(lambda: {"w": set(), "r": set()})
    for u in usage:
        key = short(u["table"])
        if u["role"] == "write":
            by_table[key]["w"].add(u["session"])
        elif u["role"] in ("read", "lookup", "sql_ref", "file"):
            by_table[key]["r"].add(u["session"])
    full_names: dict[str, str] = {}
    for u in usage:
        k = short(u["table"])
        if "." in u["table"] or k not in full_names:
            full_names[k] = u["table"]
    out = []
    for k, d in sorted(by_table.items()):
        if not d["w"]:
            cls = "STG"
        elif d["w"] and not d["r"]:
            cls = "GOLD_CANDIDATE"
        else:
            cls = "INT_CANDIDATE"
        out.append({"oracle_table": full_names[k], "written_by": ";".join(sorted(d["w"])),
                    "read_by": ";".join(sorted(d["r"])), "draft_class": cls,
                    "note": "confirm outside consumers (docs/05) before finalising"})
    return out


def mermaid(flow: dict[str, Any]) -> str:
    types = {t["name"]: t["tasktype"] for t in flow["task_instances"]}
    shape = {"Session": ("[", "]"), "Decision": ("{", "}"), "Command": ("[/", "/]"), "Worklet": ("[[", "]]"),
             "Start": ("((", "))"), "Email": (">", "]")}
    lines = ["flowchart LR"]
    ident = lambda n: re.sub(r"\W", "_", n)  # noqa: E731
    for n, t in types.items():
        l, r = shape.get(t, ("[", "]"))
        lines.append(f'    {ident(n)}{l}"{n}<br/><small>{t}</small>"{r}')
    for lk in flow["links"]:
        cond = lk["condition"].replace('"', "'")
        arrow = f'-- "{cond}" -->' if cond else "-->"
        lines.append(f"    {ident(lk['from'])} {arrow} {ident(lk['to'])}")
    return "\n".join(lines) + "\n"


def write_csv(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("")
        return
    keys = list(dict.fromkeys(k for r in rows for k in r))
    with path.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=keys)
        w.writeheader()
        w.writerows(rows)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inputs", nargs="+", help="XML files or directories (searched recursively for *.xml)")
    ap.add_argument("-o", "--out", default="output/inventory")
    args = ap.parse_args(argv)

    files: list[Path] = []
    for i in args.inputs:
        p = Path(i)
        files += sorted(p.rglob("*.xml")) if p.is_dir() else [p]
    inv: dict[str, Any] = {"files": [str(f) for f in files], "folders": {}}
    errors = []
    for fpath in files:
        try:
            parse_file(fpath, inv)
        except ET.ParseError as e:
            errors.append(f"{fpath}: {e}")
    out = Path(args.out)
    (out / "mappings").mkdir(parents=True, exist_ok=True)
    (out / "workflows").mkdir(parents=True, exist_ok=True)

    mapping_rows, trans_rows, sess_rows, wf_rows, link_rows, usage, func_rows = [], [], [], [], [], [], []
    func_total: collections.Counter[str] = collections.Counter()
    for folder, f in inv["folders"].items():
        # session → workflows (via task instances, incl. worklets referenced by workflows)
        sess_wf: dict[str, set[str]] = collections.defaultdict(set)
        wk_parent: dict[str, set[str]] = collections.defaultdict(set)
        for wf in f["workflows"].values():
            for ti in wf["task_instances"]:
                if ti["tasktype"] == "Session":
                    sess_wf[ti["taskname"]].add(wf["name"])
                elif ti["tasktype"] == "Worklet":
                    wk_parent[ti["taskname"]].add(wf["name"])
        for _ in range(5):  # nested worklets
            for wk in f["worklets"].values():
                for ti in wk["task_instances"]:
                    if ti["tasktype"] == "Session":
                        sess_wf[ti["taskname"]] |= wk_parent.get(wk["name"], set())
                    elif ti["tasktype"] == "Worklet":
                        wk_parent[ti["taskname"]] |= wk_parent.get(wk["name"], set())

        for mname, m in f["mappings"].items():
            an = mapping_analysis(m)
            m["analysis"] = an
            func_total.update(an["functions"])
            sessions = [s["name"] for s in f["sessions"].values() if s["mapping"] == mname]
            mapping_rows.append({"folder": folder, "mapping": mname, "instances": len(m["instances"]),
                                 "score": an["score"], "band": an["band"], "sessions": ";".join(sessions),
                                 "types": ";".join(f"{k}={v}" for k, v in sorted(an["type_counts"].items())),
                                 "flags": " | ".join(an["flags"])})
            for inst in m["instances"]:
                d = inst.get("definition") or {}
                trans_rows.append({"folder": folder, "mapping": mname, "instance": inst["name"],
                                   "type": inst["transformation_type"], "kind": inst["kind"],
                                   "reusable": inst["reusable"], "ports": len(d.get("ports", [])),
                                   "topo_index": m["topo_order"].index(inst["name"])})
            (out / "mappings" / f"{mname}.json").write_text(json.dumps({"folder": folder, **m}, indent=2))

        for sname, s in f["sessions"].items():
            wfs = sorted(sess_wf.get(sname, set()) or ({s["workflow"]} if s["workflow"] else set()))
            s["workflows"] = wfs
            sess_rows.append({"folder": folder, "session": sname, "mapping": s["mapping"],
                              "workflows": ";".join(wfs), "reusable": s["reusable"],
                              "treat_source_rows_as": s["attributes"].get("Treat source rows as", ""),
                              "commit_interval": s["attributes"].get("Commit Interval", ""),
                              "parameter_file": s["attributes"].get("Parameter Filename", ""),
                              "connections": ";".join(sorted({c.get("variable") or c.get("connection", "")
                                                              for c in s["connections"].values()} - {""}))})
            usage += table_usage(folder, f, s, wfs)

        for kind in ("workflows", "worklets"):
            for wname, w in f[kind].items():
                (out / "workflows" / f"{wname}.mmd").write_text(mermaid(w))
                wf_rows.append({"folder": folder, "name": wname, "kind": w["kind"],
                                "tasks": len(w["task_instances"]), "links": len(w["links"]),
                                "parameter_file": w["attributes"].get("Parameter Filename", ""),
                                "schedule": json.dumps(w["schedule"]) if w["schedule"] else ""})
                for lk in w["links"]:
                    link_rows.append({"folder": folder, "flow": wname, **lk})

    func_rows = [{"function": k, "uses": v} for k, v in func_total.most_common()]
    (out / "inventory.json").write_text(json.dumps(inv, indent=2))
    write_csv(out / "mappings.csv", mapping_rows)
    write_csv(out / "transformations.csv", trans_rows)
    write_csv(out / "sessions.csv", sess_rows)
    write_csv(out / "workflows.csv", wf_rows)
    write_csv(out / "workflow_links.csv", link_rows)
    write_csv(out / "table_usage.csv", usage)
    write_csv(out / "table_classification_draft.csv", draft_classification(usage))
    write_csv(out / "functions.csv", func_rows)

    print(f"Parsed {len(files)} file(s), {len(inv['folders'])} folder(s): "
          f"{len(mapping_rows)} mappings, {len(sess_rows)} sessions, {len(wf_rows)} workflows/worklets → {out}")
    for e in errors:
        print("ERROR", e, file=sys.stderr)
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
