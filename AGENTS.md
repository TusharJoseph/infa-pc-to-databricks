# AGENTS.md

All agent instructions for this repository live in [`CLAUDE.md`](CLAUDE.md). Read it in full before making changes.

Step-by-step procedures are packaged as skills under [`.claude/skills/`](.claude/skills/). Agents that do not load skills automatically should open the relevant `SKILL.md` before starting a step:

1. `infa-inventory` → 2. `infa-parameter-files` → 3. `medallion-layering` → 4. `infa-mapping-to-pyspark` (with references `infa-expression-language`, `oracle-sql-to-spark`) → 5. `workflow-to-databricks-job` → 6. `oracle-gold-writeback` → 7. `reconciliation`.
