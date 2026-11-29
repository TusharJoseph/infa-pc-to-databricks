"""Job parameters and Informatica parameter-value handling.

Informatica ``$$NAME`` parameters become Databricks job parameters / notebook widgets named ``NAME``.
Date parameters keep the Informatica string form in the job (e.g. ``11/28/2026 00:00:00``) so the
.prm values can be pasted unchanged; convert with :func:`as_timestamp`.
"""
from __future__ import annotations

import re
from datetime import datetime
from typing import Any, Mapping

INFA_DEFAULT_DATE_FMT = "%m/%d/%Y %H:%M:%S"
_PARAM_REF = re.compile(r"\$\$([A-Za-z_][A-Za-z0-9_]*)")


def get_params(dbutils: Any, defaults: Mapping[str, str]) -> dict[str, str]:
    """Declare a text widget per parameter and return the current values.

    In a job run, job parameters / base_parameters override the widget defaults.
    """
    out: dict[str, str] = {}
    for name, default in defaults.items():
        try:
            dbutils.widgets.text(name, str(default))
        except Exception:  # widget already declared
            pass
        out[name] = dbutils.widgets.get(name)
    return out


def substitute(text: str, params: Mapping[str, str]) -> str:
    """Replace ``$$NAME`` references (as found in SQ overrides / filters) with parameter values.

    Unknown parameters raise, so a missing parameter fails fast instead of producing bad SQL.
    """

    def repl(m: re.Match[str]) -> str:
        key = m.group(1)
        if key not in params:
            raise KeyError(f"Parameter $${key} referenced but not supplied")
        return str(params[key])

    return _PARAM_REF.sub(repl, text)


def as_timestamp(value: str, fmt: str = INFA_DEFAULT_DATE_FMT) -> datetime:
    """Parse an Informatica-format date parameter. Accepts date-only values too."""
    value = value.strip()
    for f in (fmt, "%m/%d/%Y", "%Y-%m-%d %H:%M:%S", "%Y-%m-%d"):
        try:
            return datetime.strptime(value, f)
        except ValueError:
            continue
    raise ValueError(f"Unrecognised date parameter value: {value!r}")
