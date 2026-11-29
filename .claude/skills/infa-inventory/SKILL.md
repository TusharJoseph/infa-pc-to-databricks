---
name: infa-inventory
description: Parse Informatica PowerCenter repository XML exports (mappings, mapplets, sessions, workflows, worklets) into a migration inventory with complexity scores, table usage and workflow graphs. Use first, before converting anything, and whenever new XML exports arrive.
---

# Inventory PowerCenter XML

## When to use
- Start of an assessment, or when the user drops new `.xml` exports into `input/xml/`.
- Before converting any mapping — conversions must be based on the inventory JSON, not on reading raw XML by eye.

## Steps
1. Make sure exports include dependencies (sources, targets, reusable transformations, mapplets, sessions). If a mapping references a shortcut (`SHORTCUT` element) to another folder, export that folder too.
2. Run:
   ```bash
   python .claude/skills/infa-inventory/scripts/parse_powercenter.py input/xml -o output/inventory
   ```
   Non-zero exit = some file failed to parse; the error names the file. Common cause: an export truncated by the Repository Manager, or a non-UTF-8 file with a wrong XML declaration — re-export, or fix the declared encoding.
3. Read `mappings.csv` (score, band, flags) and `table_classification_draft.csv`. Summarise for the user:
   - counts by band (Low / Medium / High), the transformation types present (`transformations.csv`), and the function list (`functions.csv`) — check every function has a shim or rule in `infa-expression-language`;
   - every flag (SQL overrides, unconnected lookups, multiple-match policies, persistent variables, hard types such as Stored Procedure / Java / Normalizer).
4. Open `workflows/<wf>.mmd` to confirm the DAG shape with the user (Mermaid renders on GitHub).

## Outputs used by later skills
| File | Used by |
|---|---|
| `mappings/<m>.json` (instances, ports, expressions, `topo_order`, field-level `connectors`) | infa-mapping-to-pyspark |
| `inventory.json` → sessions (`instance_overrides`, `connections`, attributes) | infa-mapping-to-pyspark, workflow-to-databricks-job |
| `table_usage.csv` | medallion-layering, workflow-to-databricks-job |
| `workflow_links.csv`, `workflows/*.mmd` | workflow-to-databricks-job |

## Reading the JSON correctly
- Instance `kind` is `SOURCE`, `TARGET` or `TRANSFORMATION`; the logic lives in `definition` (ports + `attributes`). A `definition` of `null` means a mapplet or a shortcut not in the export.
- Session `instance_overrides[<instance>]` **override** mapping attributes (e.g. a session-level `Sql Query`, `Source Filter`, `Lookup Sql Override`, `Table Name Prefix`, `Truncate target table option`). Always apply them on top of the mapping definition.
- Port `porttype` values: `INPUT`, `OUTPUT`, `INPUT/OUTPUT`, `LOCAL VARIABLE`, `LOOKUP`, `LOOKUP/OUTPUT`, `RETURN/LOOKUP/OUTPUT`, `MASTER` (Joiner master side). Aggregator group-by ports have `expressiontype = GROUPBY`.
- Router output ports carry `group` and `ref_field` (the input port they copy).
- `target_load_order` lists targets in load order; honour it in the notebook.

## Complexity score
Sum of per-type weights (see `WEIGHTS` in the script) + 3 per SQ override + 2 per lookup override / unconnected lookup + 0.2 per non-trivial expression port. Low < 15, Medium 15–40, High > 40. Use with the estimation table in `docs/02-migration-playbook.md`.
