# Mapping spec — {{MAPPING}}

| | |
|---|---|
| Folder / workflow / session | {{FOLDER}} / {{WORKFLOW}} / {{SESSION}} |
| Source XML | {{XML_FILE}} |
| Inventory JSON | `output/inventory/mappings/{{MAPPING}}.json` |
| Complexity score | {{SCORE}} |
| Notebook | `notebooks/{{FOLDER}}/{{WORKFLOW}}/{{SESSION}}.py` |
| Author / reviewer | |

## 1. Purpose
One paragraph in business terms.

## 2. Parameters
| Informatica | Resolved value (dev) | Databricks | Notes |
|---|---|---|---|
| `$$NAME` | | widget `NAME` | |
| `$DBConnection_X` | | n/a (data read from `stg`) | |

## 3. Sources
| SQ instance | Oracle object(s) | Class (doc 05) | Databricks table | Override SQL? | Filter / join |
|---|---|---|---|---|---|

## 4. Transformations (topological order)
| # | Instance | Type | Logic in Databricks | Informatica-specific behaviour preserved |
|---|---|---|---|---|

### Expression ports
| Instance.port | Informatica expression | PySpark | Note |
|---|---|---|---|

## 5. Targets
| Target | Load order | Session options (truncate, treat rows as, update else insert, pre/post SQL) | Class | Databricks table | Write mode |
|---|---|---|---|---|---|

## 6. Intermediate tables
Which Oracle intermediates are eliminated (→ DataFrame) or kept (→ `int`), and why (keep rule # from doc 05).

## 7. Mapping variables / watermarks
| Variable | Aggregation | Initial | Persisted in `ctl.watermark`? |
|---|---|---|---|

## 8. Reconciliation
Keys, numeric columns for L3, tolerance, known accepted differences.

## 9. Open questions
- [ ] …
