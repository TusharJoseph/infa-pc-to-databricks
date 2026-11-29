"""Runtime helpers for PySpark notebooks migrated from Informatica PowerCenter.

Modules
-------
params     job parameters / widgets, Informatica-style parameter values
expr       Informatica expression-language shims (IIF, DECODE, SUBSTR, TO_DATE, ...)
transforms transformation patterns (lookup with multiple-match policy, router, update strategy flags, sequence)
io_delta   Delta read/write/merge helpers with run metadata
io_oracle  Oracle JDBC ingest and gold publish (truncate_insert / stage_swap / partition_exchange)
audit      run/task audit rows and task values
watermark  persistent mapping-variable replacement (SETMAXVARIABLE etc.)
"""

__version__ = "0.1.0"
