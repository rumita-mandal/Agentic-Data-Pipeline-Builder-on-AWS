"""Tools the LLM agent can call. Each tool is scoped to one source file and a pending-specs dir."""
import json
import tempfile
from pathlib import Path

from .engine import run_pipeline
from .profiler import profile
from .spec import validate_spec

MAX_QUARANTINE_RATIO = 0.25

TOOL_SCHEMAS = [
    {
        "name": "profile_dataset",
        "description": "Profile the source file being onboarded: inferred column types, null "
                       "ratios, uniqueness, numeric ranges and example values from a sample.",
        "input_schema": {"type": "object", "properties": {}},
    },
    {
        "name": "validate_spec",
        "description": "Dry-run a pipeline spec with PySpark on the source and return row counts, "
                       "quarantine counts per reason, and any spec errors. Use it to iterate.",
        "input_schema": {"type": "object", "properties": {"spec": {"type": "object"}},
                         "required": ["spec"]},
    },
    {
        "name": "submit_spec",
        "description": "Submit the final spec for human review. Only valid specs whose dry run "
                       "quarantines a reasonable share of rows are accepted.",
        "input_schema": {"type": "object", "properties": {"spec": {"type": "object"}},
                         "required": ["spec"]},
    },
]


class ToolBox:
    def __init__(self, source_path, source_name, spark, pending_dir):
        self.source_path = str(source_path)
        self.source_name = source_name
        self.spark = spark
        self.pending_dir = Path(pending_dir)
        self.submitted = None
        self.validations = 0

    def _dry_run(self, spec):
        errs = validate_spec(spec)
        if errs:
            return {"ok": False, "spec_errors": errs}
        if spec["source_name"] != self.source_name:
            return {"ok": False, "spec_errors": [f"source_name must be '{self.source_name}'"]}
        try:
            with tempfile.TemporaryDirectory() as tmp:
                report = run_pipeline(self.spark, spec, self.source_path, tmp)
        except Exception as exc:  # surfaced to the model so it can fix the spec
            return {"ok": False, "run_error": f"{type(exc).__name__}: {str(exc)[:500]}"}
        report["ok"] = report["quarantine_ratio"] <= MAX_QUARANTINE_RATIO
        if not report["ok"]:
            report["hint"] = (f"{report['quarantine_ratio']:.0%} of rows quarantined (limit "
                              f"{MAX_QUARANTINE_RATIO:.0%}). Relax rules or fix types.")
        return report

    def dispatch(self, name, args):
        if name == "profile_dataset":
            return json.dumps(profile(self.source_path))
        if name == "validate_spec":
            self.validations += 1
            return json.dumps(self._dry_run(args.get("spec")))
        if name == "submit_spec":
            result = self._dry_run(args.get("spec"))
            if result.get("ok"):
                self.pending_dir.mkdir(parents=True, exist_ok=True)
                path = self.pending_dir / f"{self.source_name}.json"
                path.write_text(json.dumps(args["spec"], indent=2))
                self.submitted = args["spec"]
                return json.dumps({"submitted": True, "pending_file": str(path), "dry_run": result})
            return json.dumps({"submitted": False, "dry_run": result})
        return json.dumps({"error": f"unknown tool {name}"})
