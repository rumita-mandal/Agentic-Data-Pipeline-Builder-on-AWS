# Proof-of-value benchmark: time to onboard a new source

Question: does an agent-assisted workflow shorten onboarding a new raw source (types, rules, partitioning, tested spec)?

## Protocol
1. **Manual**: time yourself from opening the raw file to an approved, passing spec (use a stopwatch; no AI help).
2. **Heuristic baseline**: `python scripts/benchmark.py --mode offline`.
3. **LLM agent (Groq)**: `GROQ_API_KEY=... python scripts/benchmark.py --mode llm`.
4. Compare the specs on quarantine ratio and reasons, not just on time.

## Results

| Source | Manual (min) | Heuristic baseline (s) | LLM agent (s) | Notes |
|---|---|---|---|---|
| trips (CSV) | _to fill in_ | 18.2 | _to fill in_ | Heuristic time includes Spark start-up and one dry run (2026-11-30, local) |
| orders (JSONL) | _to fill in_ | 7.1 | _to fill in_ | same |

Raw outputs are saved in `docs/benchmarks/`. Cells marked _to fill in_ have not been measured yet.
