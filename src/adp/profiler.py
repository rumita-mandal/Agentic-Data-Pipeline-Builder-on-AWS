"""Lightweight profiler used by the agent: reads a sample and infers column types and stats."""
import json
import re
from pathlib import Path

import pandas as pd

_INT = re.compile(r"^[+-]?\d+$")
_FLOAT = re.compile(r"^[+-]?(\d+\.\d*|\.\d+|\d+)([eE][+-]?\d+)?$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_TS = re.compile(r"^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}(:\d{2})?(\.\d+)?(Z|[+-]\d{2}:?\d{2})?$")
_BOOL = {"true", "false"}
MATCH_THRESHOLD = 0.9  # tolerate dirty rows: they are quarantined by the engine, not ignored


def detect_format(path):
    return "csv" if Path(path).suffix.lower() == ".csv" else "jsonl"


def _load_sample(path, fmt, n):
    if fmt == "csv":
        df = pd.read_csv(path, nrows=n, dtype=str, keep_default_na=True)
        return {c: [None if pd.isna(v) else str(v) for v in df[c]] for c in df.columns}
    rows = []
    with open(path) as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
            if len(rows) >= n:
                break
    cols = {}
    for r in rows:
        for k in r:
            cols.setdefault(k, [])
    for k in cols:
        cols[k] = [None if r.get(k) is None else str(r.get(k)) for r in rows]
    return cols


def infer_type(values):
    vals = [v.strip() for v in values if v is not None and v.strip() != ""]
    if not vals:
        return "string"

    def share(pred):
        return sum(1 for v in vals if pred(v)) / len(vals)

    if share(lambda v: v.lower() in _BOOL) >= MATCH_THRESHOLD:
        return "boolean"
    if share(lambda v: bool(_INT.match(v))) >= MATCH_THRESHOLD:
        return "long"
    if share(lambda v: bool(_FLOAT.match(v))) >= MATCH_THRESHOLD:
        return "double"
    if share(lambda v: bool(_DATE.match(v))) >= MATCH_THRESHOLD:
        return "date"
    if share(lambda v: bool(_TS.match(v))) >= MATCH_THRESHOLD:
        return "timestamp"
    return "string"


def profile(path, sample_rows=5000):
    fmt = detect_format(path)
    data = _load_sample(path, fmt, sample_rows)
    n = len(next(iter(data.values()))) if data else 0
    columns = []
    for name, vals in data.items():
        present = [v for v in vals if v is not None and v.strip() != ""]
        typ = infer_type(vals)
        info = {
            "name": name,
            "type": typ,
            "null_ratio": round(1 - len(present) / n, 4) if n else 0.0,
            "distinct": len(set(present)),
            "unique_ratio": round(len(set(present)) / len(present), 4) if present else 0.0,
            "examples": list(dict.fromkeys(present))[:3],
        }
        if typ in ("long", "double"):
            nums = [float(v) for v in present if _FLOAT.match(v.strip())]
            if nums:
                info["min"], info["max"] = min(nums), max(nums)
        columns.append(info)
    return {"format": fmt, "sampled_rows": n, "columns": columns}
