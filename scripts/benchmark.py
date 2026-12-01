"""Time agent-assisted onboarding of the sample sources and save results to docs/benchmarks/.

    python scripts/benchmark.py --mode offline
    GROQ_API_KEY=... python scripts/benchmark.py --mode llm

The manual baseline cannot be measured by a script: time yourself onboarding the same source
by hand (inspect data, write types, rules, partitioning, test) and record it in docs/BENCHMARK.md.
"""
import argparse
import json
import sys
import tempfile
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "src"))

from adp.agent import onboard  # noqa: E402
from adp.engine import get_spark  # noqa: E402
from adp.toolbox import ToolBox  # noqa: E402

SOURCES = [("trips", "data/sample/trips_sample.csv"), ("orders", "data/sample/orders_sample.jsonl")]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["offline", "llm"], required=True)
    a = ap.parse_args()
    spark = get_spark("adp-bench")
    results = []
    for name, path in SOURCES:
        with tempfile.TemporaryDirectory() as tmp:
            tb = ToolBox(ROOT / path, name, spark, tmp)
            r = onboard(tb, offline=(a.mode == "offline"))
        results.append({"source": name, "mode": a.mode, "seconds": r["seconds"], "turns": r["turns"],
                        "validations": r["validations"], "spec_accepted": r["spec"] is not None})
    out = ROOT / "docs" / "benchmarks"
    out.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    (out / f"{a.mode}_{stamp}.json").write_text(json.dumps(results, indent=2))
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
