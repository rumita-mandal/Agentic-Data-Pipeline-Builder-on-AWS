"""Command line: profile | onboard | approve | run."""
import argparse
import json
import os
import shutil
import sys
from pathlib import Path

from .agent import DEFAULT_MODEL, onboard
from .engine import get_spark, run_pipeline
from .profiler import profile
from .spec import load_spec
from .toolbox import ToolBox


def main(argv=None):
    p = argparse.ArgumentParser(prog="adp")
    sub = p.add_subparsers(dest="cmd", required=True)

    s = sub.add_parser("profile", help="profile a source file")
    s.add_argument("source")

    s = sub.add_parser("onboard", help="agent proposes a spec for a new source")
    s.add_argument("--source", required=True)
    s.add_argument("--name", required=True)
    s.add_argument("--offline", action="store_true", help="heuristic baseline, no API key needed")
    s.add_argument("--model", default=DEFAULT_MODEL)
    s.add_argument("--pending-dir", default="specs/pending")

    s = sub.add_parser("approve", help="human approval: promote a pending spec")
    s.add_argument("--name", required=True)
    s.add_argument("--pending-dir", default="specs/pending")
    s.add_argument("--approved-dir", default="specs/approved")

    s = sub.add_parser("run", help="run the pipeline for an approved spec")
    s.add_argument("--spec", required=True)
    s.add_argument("--input", required=True)
    s.add_argument("--out", required=True)
    s.add_argument("--s3-endpoint", default=None, help="e.g. http://localhost:4566 for LocalStack")

    a = p.parse_args(argv)

    if a.cmd == "profile":
        print(json.dumps(profile(a.source), indent=2))
    elif a.cmd == "onboard":
        if not a.offline and not os.environ.get("GROQ_API_KEY"):
            print("GROQ_API_KEY is not set. Get a free key at https://console.groq.com "
                  "or use --offline.", file=sys.stderr)
            return 2
        spark = get_spark("adp-onboard")
        tb = ToolBox(a.source, a.name, spark, a.pending_dir)
        res = onboard(tb, offline=a.offline, model=a.model)
        print(json.dumps({k: v for k, v in res.items() if k != "spec"}, indent=2))
        if not res["spec"]:
            print("No valid spec was submitted.", file=sys.stderr)
            return 1
        print(f"Pending spec: {a.pending_dir}/{a.name}.json  (review it, then `adp approve`)")
    elif a.cmd == "approve":
        src = Path(a.pending_dir) / f"{a.name}.json"
        load_spec(src)  # refuse to approve an invalid spec
        Path(a.approved_dir).mkdir(parents=True, exist_ok=True)
        shutil.move(str(src), Path(a.approved_dir) / src.name)
        print(f"Approved: {a.approved_dir}/{src.name}")
    elif a.cmd == "run":
        spec = load_spec(a.spec)
        spark = get_spark("adp-run", s3_endpoint=a.s3_endpoint)
        print(json.dumps(run_pipeline(spark, spec, a.input, a.out), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
