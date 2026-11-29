#!/usr/bin/env python3
"""Classify every Oracle table touched by in-scope workflows (docs/05-intermediate-table-elimination.md).

Usage:
    python classify_tables.py output/inventory [--consumers input/oracle_consumers/consumers.csv]
                              [--run-history input/run_history/sessions.csv] [--restart-minutes 15]
                              [--catalog dw] -o output/inventory/table_classification.csv

--consumers CSV columns:   oracle_table, consumer, evidence   (evidence: dependency | awr | report | extract | grant | user)
                           One row per piece of evidence that something OUTSIDE the migrated workflows reads the table.
                           'grant' alone is treated as a hint (flagged), not proof.
--run-history CSV columns: session, avg_minutes

Classes: STG, INT_ELIMINATE, INT_KEEP, GOLD, GOLD_INT, EXTERNAL_TARGET (see docs/05).
Existing manual decisions are preserved: if the output file exists, rows with approved_by filled in are kept as-is.
"""
from __future__ import annotations

import argparse
import collections
import csv
import json
import sys
from pathlib import Path


def short(t: str) -> str:
    return t.split(".")[-1].upper()


def read_csv(p: Path | None) -> list[dict[str, str]]:
    if not p or not p.exists():
        return []
    with p.open(newline="", encoding="utf-8") as fh:
        return list(csv.DictReader(fh))


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("inventory")
    ap.add_argument("--consumers")
    ap.add_argument("--run-history")
    ap.add_argument("--external-writers", help="CSV oracle_table,writer for out-of-scope processes writing a target")
    ap.add_argument("--restart-minutes", type=float, default=15)
    ap.add_argument("--catalog", default="${catalog}")
    ap.add_argument("-o", "--out")
    args = ap.parse_args(argv)

    inv_dir = Path(args.inventory)
    out = Path(args.out) if args.out else inv_dir / "table_classification.csv"
    inv = json.loads((inv_dir / "inventory.json").read_text())
    usage = read_csv(inv_dir / "table_usage.csv")
    consumers = collections.defaultdict(list)
    for r in read_csv(Path(args.consumers) if args.consumers else None):
        consumers[short(r["oracle_table"])].append(f"{r.get('evidence', '?')}:{r.get('consumer', '?')}")
    durations = {r["session"]: float(r.get("avg_minutes") or 0) for r in read_csv(Path(args.run_history) if args.run_history else None)}
    ext_writers = collections.defaultdict(list)
    for r in read_csv(Path(args.external_writers) if args.external_writers else None):
        ext_writers[short(r["oracle_table"])].append(r.get("writer", "?"))

    # truncate option per (session, target instance) → appending targets are stateful (keep rule 6)
    truncates: dict[tuple[str, str], str] = {}
    sess_wf: dict[str, set[str]] = collections.defaultdict(set)
    for f in inv["folders"].values():
        for s in f["sessions"].values():
            for inst, o in s["instance_overrides"].items():
                truncates[(s["name"], inst)] = o.get("Truncate target table option", "")
            sess_wf[s["name"]] |= set(s.get("workflows") or ([s["workflow"]] if s.get("workflow") else []))

    tables: dict[str, dict] = {}
    for u in usage:
        k = short(u["table"])
        t = tables.setdefault(k, {"name": u["table"], "w": set(), "r": set(), "append_writers": set()})
        if "." in u["table"]:
            t["name"] = u["table"]
        if u["role"] == "write":
            t["w"].add(u["session"])
            if truncates.get((u["session"], u["instance"]), "").upper() != "YES":
                t["append_writers"].add(u["session"])
        elif u["role"] in ("read", "lookup", "sql_ref", "file"):
            t["r"].add(u["session"])

    previous = {short(r["oracle_table"]): r for r in read_csv(out) if r.get("approved_by")}
    rows = []
    for k, t in sorted(tables.items()):
        if k in previous:
            rows.append(previous[k])
            continue
        ev = consumers.get(k, [])
        strong = [e for e in ev if not e.startswith("grant:")]
        keep_rule, reason, cls = "", "", ""
        if not t["w"]:
            cls, reason = "STG", "read only by in-scope sessions"
        elif ext_writers.get(k):
            cls, reason = "EXTERNAL_TARGET", "also written by: " + ", ".join(ext_writers[k])
        elif strong:
            cls = "GOLD_INT" if t["r"] else "GOLD"
            reason = "outside consumers: " + "; ".join(strong)
        elif not t["r"]:
            cls = "GOLD"
            reason = "final target with no in-scope reader" + (" (only grant evidence: confirm)" if ev else
                                                               " — no consumer evidence supplied: CONFIRM")
        else:
            readers, writers = t["r"], t["w"]
            wf_w = set().union(*(sess_wf[s] for s in writers)) if writers else set()
            wf_r = set().union(*(sess_wf[s] for s in readers)) if readers else set()
            if t["append_writers"]:
                keep_rule, reason = "6", "accumulates across runs (target not truncated): " + ", ".join(sorted(t["append_writers"]))
            elif len(readers) >= 2:
                keep_rule, reason = "1", "fan-out to " + ", ".join(sorted(readers))
            elif wf_w != wf_r:
                keep_rule, reason = "2", f"crosses workflow boundary {sorted(wf_w)} → {sorted(wf_r)}"
            elif any(durations.get(s, 0) > args.restart_minutes for s in writers):
                keep_rule, reason = "3", f"producer runs > {args.restart_minutes} min"
            cls = "INT_KEEP" if keep_rule else "INT_ELIMINATE"
            if not keep_rule:
                reason = f"single producer {sorted(writers)} → single consumer {sorted(readers)}, same workflow"
            if ev:
                reason += " (grant evidence only: confirm no outside reader)"
        layer = {"STG": "stg", "INT_KEEP": "int", "GOLD": "gold", "GOLD_INT": "gold", "EXTERNAL_TARGET": "gold"}.get(cls)
        dbx = f"{args.catalog}.{layer}.{k.lower() if layer != 'stg' else t['name'].lower().replace('.', '__')}" if layer \
            else "dataframe:" + "+".join(sorted(t["w"] | t["r"]))
        rows.append({"oracle_table": t["name"], "written_by": ";".join(sorted(t["w"])), "read_by": ";".join(sorted(t["r"])),
                     "outside_consumers": "; ".join(ev) or "none_found", "class": cls, "keep_rule": keep_rule,
                     "databricks_table": dbx, "publish_strategy": "stage_swap" if cls.startswith("GOLD") or cls == "EXTERNAL_TARGET" else "",
                     "decision_reason": reason, "approved_by": ""})
    out.parent.mkdir(parents=True, exist_ok=True)
    with out.open("w", newline="", encoding="utf-8") as fh:
        w = csv.DictWriter(fh, fieldnames=["oracle_table", "written_by", "read_by", "outside_consumers", "class", "keep_rule",
                                           "databricks_table", "publish_strategy", "decision_reason", "approved_by"])
        w.writeheader()
        w.writerows(rows)
    counts = collections.Counter(r["class"] for r in rows)
    print(f"{len(rows)} tables → {out}: " + ", ".join(f"{k}={v}" for k, v in sorted(counts.items())))
    return 0


if __name__ == "__main__":
    sys.exit(main())
