# Working in this repo with Claude Code

## Commands
- `make test` runs the suite (needs Java 17+). `make demo` runs the offline end-to-end flow.
- Everything is run with `PYTHONPATH=src` (the Makefile sets it; `pytest.ini` does too).

## Architecture rules
- The engine only executes **validated specs** (`adp.spec.validate_spec`). Never add a code path that executes model-generated code or unvalidated Spark SQL.
- New derived-column functions must be added to `SAFE_FUNCTIONS` deliberately, with a test.
- Every input row must end in `curated/` or `quarantine/`. Do not drop rows silently; keep the reconciliation check.
- Agent output goes to `specs/pending/`. Only a human running `adp approve` promotes it to `specs/approved/`.

## Testing conventions
- Engine tests assert exact row counts and exact quarantine reasons on small inline datasets.
- Agent tests use a scripted fake Groq client; live-API results belong in `docs/BENCHMARK.md`, never invented.

## Workflow used to build this project
Plan the spec contract first, write tests for the behaviour, implement, run the suite, then run the CLI end to end and compare the output with expectations. Claude Code was used for implementation and test-writing; design decisions (spec as the agent/engine contract, quarantine instead of drop, human approval gate) are documented in `docs/ARCHITECTURE.md`.
