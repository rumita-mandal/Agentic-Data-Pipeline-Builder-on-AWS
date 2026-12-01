# Agentic Data Pipeline Builder on AWS

A spec-driven **PySpark** data pipeline (S3-style data lake → typed, validated, partitioned **Parquet**, queryable with **Athena**) plus an **agentic onboarding workflow**: an LLM agent (Groq API) profiles a new raw data source, drafts a pipeline spec, dry-runs it on Spark, and submits it for **human approval**.

It is a proof of value for applying agentic development to the data engineering lifecycle.

## How it works

```
raw CSV/JSONL ──► adp.engine (PySpark) ──┬─► curated/  partitioned Parquet ──► Glue table ──► Athena
                     ▲                    └─► quarantine/ bad rows + reasons (JSON lines)
                     │ validated JSON spec
   adp onboard ──► agent: profile → draft spec → dry-run → refine → submit ──► specs/pending/ ──(human: adp approve)──► specs/approved/
```

- **Engine (`src/adp/engine.py`)**: reads everything as strings, casts to the spec types, applies rules (`not_null`, `range`, `allowed_values`, `regex`), de-duplicates on the primary key, derives columns, and writes partitioned Parquet. Every input row lands in exactly one of `curated/` or `quarantine/`; the run **fails if input ≠ curated + quarantined** (reconciliation).
- **Spec (`src/adp/spec.py`)**: JSON contract between agent and engine. Derived-column expressions are limited to an allowlist of Spark functions, so a generated spec cannot call things like `reflect()`.
- **Agent (`src/adp/agent.py`, `toolbox.py`)**: Groq API tool-calling loop (default model `llama-3.3-70b-versatile`, override with `GROQ_MODEL`) with three tools (`profile_dataset`, `validate_spec`, `submit_spec`). The agent produces a *spec*, not executable code; a submission is accepted only if the spec is valid and the dry run quarantines ≤ 25% of rows. A deterministic heuristic baseline (`heuristics.py`, `--offline`) runs the same path without an API key.
- **Infrastructure (`terraform/`)**: encrypted, private S3 zones (raw/curated/quarantine/Athena results), Glue database and partition-projected table, Athena workgroup, least-privilege IAM role for the job.
- **CI (`.github/workflows/ci.yml`)**: pytest on Python 3.11/3.12 with Java 17, plus `terraform validate`.

## Quick start

Requires Python 3.11+ and Java 17+.

```bash
pip install -r requirements-dev.txt
make test          # 20 tests
make demo          # offline onboarding -> approve -> run on the sample trips data
```

With a free Groq API key (https://console.groq.com), let the LLM propose the spec for a different source. Free-tier rate limits apply:

```bash
export GROQ_API_KEY=...
python -m adp onboard --source data/sample/orders_sample.jsonl --name orders
python -m adp approve --name orders
python -m adp run --spec specs/approved/orders.json --input data/sample/orders_sample.jsonl --out out/orders
```

## Sample result (offline spec, `data/sample/trips_sample.csv`)

The sample data is synthetic and deliberately dirty (nulls, negative fares, bad timestamps, duplicates).

| Input rows | Curated | Quarantined | Quarantine reasons |
|---|---|---|---|
| 2,040 | 1,931 | 109 | duplicate:trip_id 38, null:fare_amount 31, range:fare_amount 21, cast_failed:pickup_datetime 20 |

## What has and has not been verified

| Item | Status |
|---|---|
| Engine, spec validation, profiler, heuristics, agent loop | Covered by 20 pytest tests; run locally on Spark 3.5.3 / Java 21 |
| LLM tool-calling loop | Tested against a scripted fake Groq client. **Not yet run against the live API** in this repo; run `make agent-demo` with a key and record the result in `docs/BENCHMARK.md` |
| Reading/writing `s3a://` (`--s3-endpoint`, LocalStack) | Code path exists; **not tested** |
| Terraform | Written to be `validate`-clean; CI runs `terraform validate`. **Not applied to a real AWS account** |

## Repository layout

```
src/adp/      engine, spec, profiler, heuristics, agent, toolbox, cli
tests/        pytest suite
specs/        pending/ (agent output) and approved/ (human-approved) specs
terraform/    S3, Glue, Athena, IAM
docs/         ARCHITECTURE.md, BENCHMARK.md
scripts/      sample data generator, benchmark
CLAUDE.md     conventions for working in this repo with Claude Code
```

## Limitations

Batch only; single-source spec; local Spark by default; heuristics are simple name/type based rules; the agent is bounded to the spec vocabulary by design.
