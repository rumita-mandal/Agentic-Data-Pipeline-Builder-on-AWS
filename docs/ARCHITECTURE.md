# Architecture and design decisions

```mermaid
flowchart LR
  RAW[(S3 raw)] --> ENG[PySpark engine]
  SPEC[Approved spec] --> ENG
  ENG --> CUR[(S3 curated Parquet, partitioned)]
  ENG --> Q[(S3 quarantine JSONL)]
  CUR --> GLUE[Glue table, partition projection] --> ATH[Athena]
  SRC[New raw source] --> AG[Agent: profile, draft, dry-run, refine]
  AG --> PEND[specs/pending] --> HUM{Human review} --> SPEC
```

## Decisions
1. **Spec as the contract.** The agent emits JSON, not code. That keeps its output reviewable in a pull request, testable, and safe to execute. Trade-off: it can only express what the spec vocabulary supports.
2. **Quarantine, don't drop.** Bad rows keep their raw values plus reasons, so data issues can be triaged and replayed. A reconciliation check fails the run if any row is unaccounted for.
3. **Read as strings, cast ourselves.** Spark's own inference hides dirty values; casting explicitly lets us tell "missing" apart from "malformed".
4. **Human approval gate.** Agent output lands in `specs/pending/`; `adp approve` re-validates and promotes it.
5. **Allowlisted expressions.** Derived columns are Spark SQL, so only a small set of pure functions is permitted.
6. **Partition projection in Glue.** Avoids crawlers and `MSCK REPAIR TABLE` for date-partitioned data.
7. **Heuristic baseline.** The same pipeline runs without an LLM, which gives a reference point for judging what the agent adds.
