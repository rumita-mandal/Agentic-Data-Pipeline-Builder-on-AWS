"""Deterministic baseline that turns a profile into a spec.

It is used (a) as the offline mode of the CLI, (b) as the baseline the LLM agent is
compared against, and (c) as the fallback when no API key is available.
"""
import re

_NONNEG_HINTS = ("fare", "amount", "price", "distance", "quantity", "total", "count", "duration", "tip")
_TIME_SUFFIX = re.compile(r"_(datetime|timestamp|time|ts|at)$")


def propose_spec(profile, source_name):
    cols, rules, derived, partition = [], [], [], []
    key = None
    for c in profile["columns"]:
        cols.append({"name": c["name"], "type": c["type"], "nullable": c["null_ratio"] > 0.05})
        if key is None and c["name"].lower().endswith("id") and c["unique_ratio"] >= 0.95:
            key = [c["name"]]
        if c["type"] in ("long", "double") and any(h in c["name"].lower() for h in _NONNEG_HINTS):
            rules.append({"type": "range", "column": c["name"], "min": 0})
        if c["type"] in ("timestamp", "date") and not partition:
            base = _TIME_SUFFIX.sub("", c["name"])
            dname = f"{base}_date"
            if dname not in [x["name"] for x in profile["columns"]]:
                derived.append({"name": dname, "expr": f"to_date({c['name']})"})
                partition.append(dname)
    spec = {"source_name": source_name, "format": profile["format"], "columns": cols,
            "derived": derived, "rules": rules, "partition_by": partition}
    if key:
        spec["primary_key"] = key
    return spec
