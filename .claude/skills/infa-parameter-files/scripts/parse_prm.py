#!/usr/bin/env python3
"""Parse PowerCenter parameter files (.prm) and resolve values per workflow / session scope.

Usage:
    python parse_prm.py <file.prm or directory> [...] -o output/params [--inventory output/inventory]

Section headings recognised (PowerCenter 9.x/10.x):
    [Global]
    [Service:<IS name>]
    [<folder>.WF:<workflow>]
    [<folder>.WF:<workflow>.WT:<worklet>[.WT:<nested>...]]
    [<folder>.WF:<workflow>[.WT:<worklet>...].ST:<session>]
    [<folder>.ST:<session>]            (session in any workflow of the folder)
    [<folder>.<session>]               (legacy form, treated like <folder>.ST:<session>)

Precedence when resolving a session (most specific wins):
    workflow+worklet+session > workflow+session > folder+session > worklet > workflow > Service > Global

Outputs:
    params.json            {"sections": {...}, "resolved": {"<folder>.<workflow>": {"workflow": {...}, "sessions": {...}}}}
    params_flat.csv        scope, name, value, kind, databricks_target
    job_parameters/<workflow>.json   workflow-scope $$ parameters → Databricks job parameters
"""
from __future__ import annotations

import argparse
import csv
import json
import re
import sys
from pathlib import Path
from typing import Any

HEADER = re.compile(r"^\s*\[(.+?)\]\s*$")
BUILTIN = {"$PMRootDir", "$PMSessionLogDir", "$PMBadFileDir", "$PMCacheDir", "$PMTargetFileDir",
           "$PMSourceFileDir", "$PMExtProcDir", "$PMTempDir", "$PMWorkflowLogDir", "$PMLookupFileDir",
           "$PMStorageDir"}


def classify(name: str) -> tuple[str, str]:
    """Return (kind, databricks_target) for a parameter name."""
    if name.startswith("$$"):
        return "user", f"job parameter {name[2:]}"
    if name.startswith("$DBConnection") or name.startswith("$AppConnection") or name.startswith("$LoaderConnection"):
        return "connection", "secret scope (bundle variable)"
    if name.startswith("$InputFile") or name.startswith("$SourceFile"):
        return "input_file", "UC Volume path (job parameter)"
    if name.startswith("$OutputFile") or name.startswith("$TargetFile"):
        return "output_file", "UC Volume path (job parameter)"
    if name.startswith("$BadFile"):
        return "bad_file", "rejects Delta table (not needed)"
    if name.startswith("$PMSessionLogFile") or name.startswith("$PMWorkflowLogFile"):
        return "log", "not needed (job run logs)"
    if name in BUILTIN:
        return "builtin_dir", "bundle variable / Volume root"
    if name.startswith("$Param"):
        return "session_param", "job parameter"
    if name.startswith("$"):
        return "other_builtin", "review"
    return "unknown", "review"


def parse_scope(header: str) -> dict[str, Any]:
    h = header.strip()
    if h.lower() == "global":
        return {"level": "global"}
    if h.lower().startswith("service:"):
        return {"level": "service", "service": h.split(":", 1)[1]}
    folder, _, rest = h.partition(".")
    if not rest:
        return {"level": "unknown", "raw": h}
    parts = rest.split(".")
    wf, worklets, session = None, [], None
    for p in parts:
        if p.upper().startswith("WF:"):
            wf = p[3:]
        elif p.upper().startswith("WT:"):
            worklets.append(p[3:])
        elif p.upper().startswith("ST:"):
            session = p[3:]
        elif ":" not in p and len(parts) == 1:
            session = p  # legacy [folder.session]
    if session and wf:
        level = "wf_worklet_session" if worklets else "wf_session"
    elif session:
        level = "folder_session"
    elif worklets:
        level = "worklet"
    elif wf:
        level = "workflow"
    else:
        level = "unknown"
    return {"level": level, "folder": folder, "workflow": wf, "worklets": worklets, "session": session}


def parse_file(path: Path) -> list[dict[str, Any]]:
    sections: list[dict[str, Any]] = []
    current: dict[str, Any] | None = None
    for lineno, raw in enumerate(path.read_text(encoding="utf-8", errors="replace").splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#") or line.startswith(";"):
            continue
        m = HEADER.match(line)
        if m:
            current = {"header": m.group(1), "scope": parse_scope(m.group(1)), "file": str(path), "params": {}}
            sections.append(current)
            continue
        if "=" not in line:
            print(f"WARN {path}:{lineno}: ignored line without '=': {line}", file=sys.stderr)
            continue
        if current is None:
            current = {"header": "Global", "scope": {"level": "global"}, "file": str(path), "params": {}}
            sections.append(current)
        name, _, value = line.partition("=")
        current["params"][name.strip()] = value.strip()
    return sections


RANK = {"global": 0, "service": 1, "workflow": 2, "worklet": 3, "folder_session": 4, "wf_session": 5,
        "wf_worklet_session": 6}


def resolve(sections: list[dict[str, Any]]) -> dict[str, Any]:
    workflows: dict[tuple[str, str], dict[str, Any]] = {}
    for s in sections:
        sc = s["scope"]
        if sc.get("workflow"):
            workflows.setdefault((sc["folder"], sc["workflow"]), {"sessions": set(), "worklets": set()})
            if sc.get("session"):
                workflows[(sc["folder"], sc["workflow"])]["sessions"].add((tuple(sc["worklets"]), sc["session"]))

    def applies(sc: dict[str, Any], folder: str, wf: str, worklets: tuple[str, ...], session: str | None) -> bool:
        lvl = sc["level"]
        if lvl in ("global", "service"):
            return True
        if sc.get("folder") != folder:
            return False
        if lvl == "workflow":
            return sc["workflow"] == wf
        if lvl == "worklet":
            return sc["workflow"] in (wf, None) and tuple(sc["worklets"]) == worklets[: len(sc["worklets"])] and bool(worklets)
        if session is None:
            return False
        if lvl == "folder_session":
            return sc["session"] == session
        if lvl == "wf_session":
            return sc["workflow"] == wf and sc["session"] == session and not worklets
        if lvl == "wf_worklet_session":
            return sc["workflow"] == wf and tuple(sc["worklets"]) == worklets and sc["session"] == session
        return False

    def collect(folder, wf, worklets, session):
        vals: dict[str, dict[str, str]] = {}
        for s in sorted(sections, key=lambda x: RANK.get(x["scope"]["level"], -1)):
            if applies(s["scope"], folder, wf, worklets, session):
                for k, v in s["params"].items():
                    vals[k] = {"value": v, "from": s["header"]}
        return vals

    out: dict[str, Any] = {}
    for (folder, wf), info in workflows.items():
        entry = {"workflow": collect(folder, wf, (), None), "sessions": {}}
        for worklets, sess in sorted(info["sessions"]):
            key = ".".join([*worklets, sess])
            entry["sessions"][key] = collect(folder, wf, worklets, sess)
        out[f"{folder}.{wf}"] = entry
    # folder-level session sections not tied to a workflow
    for s in sections:
        sc = s["scope"]
        if sc["level"] == "folder_session":
            out.setdefault(f"{sc['folder']}.*", {"workflow": {}, "sessions": {}})["sessions"][sc["session"]] = \
                collect(sc["folder"], "*", (), sc["session"])
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inputs", nargs="+")
    ap.add_argument("-o", "--out", default="output/params")
    args = ap.parse_args(argv)
    files: list[Path] = []
    for i in args.inputs:
        p = Path(i)
        files += sorted([*p.rglob("*.prm"), *p.rglob("*.par"), *p.rglob("*.txt")]) if p.is_dir() else [p]
    sections = [s for f in files for s in parse_file(f)]
    resolved = resolve(sections)

    out = Path(args.out)
    (out / "job_parameters").mkdir(parents=True, exist_ok=True)
    (out / "params.json").write_text(json.dumps({"files": [str(f) for f in files], "sections": sections,
                                                 "resolved": resolved}, indent=2))
    rows = []
    for s in sections:
        for k, v in s["params"].items():
            kind, target = classify(k)
            rows.append({"file": s["file"], "scope": s["header"], "level": s["scope"]["level"], "name": k,
                         "value": v, "kind": kind, "databricks_target": target,
                         "references_builtin": "yes" if re.search(r"\$PM\w+", v) else ""})
    with (out / "params_flat.csv").open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0].keys()) if rows else ["name"])
        w.writeheader()
        w.writerows(rows)
    for key, entry in resolved.items():
        if key.endswith(".*"):
            continue
        wf = key.split(".", 1)[1]
        user = {k[2:]: v["value"] for k, v in entry["workflow"].items() if k.startswith("$$")}
        for sess_vals in entry["sessions"].values():  # session-only $$ params also become job params (defaults)
            for k, v in sess_vals.items():
                if k.startswith("$$") and k[2:] not in user:
                    user[k[2:]] = v["value"]
        (out / "job_parameters" / f"{wf}.json").write_text(json.dumps(
            [{"name": k, "default": v} for k, v in sorted(user.items())], indent=2))
    print(f"Parsed {len(files)} file(s), {len(sections)} section(s), {len(resolved)} workflow scope(s) → {out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
