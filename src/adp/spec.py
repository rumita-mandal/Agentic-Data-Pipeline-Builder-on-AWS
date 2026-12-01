"""Pipeline spec: the contract between the agent (or a human) and the PySpark engine.

A spec is plain JSON, so it can be reviewed in a pull request. Everything the engine
executes comes from a validated spec; the agent never supplies arbitrary code.
"""
import json
import re
from pathlib import Path

TYPES = {"string", "int", "long", "double", "boolean", "timestamp", "date"}
FORMATS = {"csv", "jsonl"}
RULE_TYPES = {"not_null", "range", "allowed_values", "regex"}

# Derived-column expressions are Spark SQL. Only these functions are allowed so a
# generated spec cannot call things like reflect() or other side-effecting functions.
SAFE_FUNCTIONS = {
    "to_date", "to_timestamp", "year", "month", "dayofmonth", "hour", "date_format",
    "lower", "upper", "trim", "concat", "coalesce", "round", "abs", "substring", "length",
}
_NAME = re.compile(r"^[a-z][a-z0-9_]*$")
_CALL = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)\s*\(")


class SpecError(ValueError):
    pass


def check_expr(expr):
    """Return a list of problems with a derived-column expression."""
    problems = []
    if not isinstance(expr, str) or not expr.strip():
        return ["expression must be a non-empty string"]
    if ";" in expr or "--" in expr or "/*" in expr:
        problems.append("expression contains forbidden characters")
    for fn in _CALL.findall(expr):
        if fn.lower() not in SAFE_FUNCTIONS:
            problems.append(f"function '{fn}' is not allowed")
    return problems


def validate_spec(spec):
    """Return a list of human-readable errors (empty list means valid)."""
    if not isinstance(spec, dict):
        return ["spec must be a JSON object"]
    errs = []
    name = spec.get("source_name")
    if not isinstance(name, str) or not _NAME.match(name):
        errs.append("source_name must match [a-z][a-z0-9_]*")
    if spec.get("format") not in FORMATS:
        errs.append(f"format must be one of {sorted(FORMATS)}")

    cols = spec.get("columns")
    names = []
    if not isinstance(cols, list) or not cols:
        errs.append("columns must be a non-empty list")
        cols = []
    for c in cols:
        if not isinstance(c, dict) or not isinstance(c.get("name"), str):
            errs.append("every column needs a string 'name'")
            continue
        if c.get("type") not in TYPES:
            errs.append(f"column '{c['name']}': type must be one of {sorted(TYPES)}")
        names.append(c["name"])
    if len(set(names)) != len(names):
        errs.append("duplicate column names")

    derived = spec.get("derived", [])
    dnames = []
    for d in derived:
        if not isinstance(d, dict) or not isinstance(d.get("name"), str):
            errs.append("every derived column needs a string 'name'")
            continue
        if d["name"] in names:
            errs.append(f"derived column '{d['name']}' clashes with a source column")
        dnames.append(d["name"])
        errs += [f"derived '{d['name']}': {p}" for p in check_expr(d.get("expr"))]
    known = set(names) | set(dnames)

    for k in spec.get("primary_key", []):
        if k not in names:
            errs.append(f"primary_key column '{k}' is not a source column")
    for p in spec.get("partition_by", []):
        if p not in known:
            errs.append(f"partition_by column '{p}' is unknown")

    for r in spec.get("rules", []):
        if not isinstance(r, dict) or r.get("type") not in RULE_TYPES:
            errs.append(f"rule type must be one of {sorted(RULE_TYPES)}")
            continue
        if r.get("column") not in known:
            errs.append(f"rule {r['type']}: unknown column '{r.get('column')}'")
        if r["type"] == "range":
            lo, hi = r.get("min"), r.get("max")
            if lo is None and hi is None:
                errs.append("range rule needs min and/or max")
            for v in (lo, hi):
                if v is not None and not isinstance(v, (int, float)):
                    errs.append("range min/max must be numbers")
        if r["type"] == "allowed_values" and not (isinstance(r.get("values"), list) and r["values"]):
            errs.append("allowed_values rule needs a non-empty 'values' list")
        if r["type"] == "regex":
            try:
                re.compile(r.get("pattern", ""))
            except (re.error, TypeError):
                errs.append("regex rule needs a valid 'pattern'")
    return errs


def load_spec(path):
    spec = json.loads(Path(path).read_text())
    errs = validate_spec(spec)
    if errs:
        raise SpecError("; ".join(errs))
    return spec
