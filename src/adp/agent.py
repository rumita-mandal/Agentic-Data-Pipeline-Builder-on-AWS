"""LLM onboarding agent (Groq tool-calling loop) with a deterministic offline fallback.

Flow: profile -> draft spec -> dry-run on Spark -> refine -> submit to `specs/pending/`.
A human then runs `adp approve`, which promotes the spec. The agent never writes code that
is executed; it only produces a JSON spec that the engine validates.
"""
import json
import os
import time

from .heuristics import propose_spec
from .profiler import profile
from .toolbox import TOOL_SCHEMAS, ToolBox

DEFAULT_MODEL = os.environ.get("GROQ_MODEL", "llama-3.3-70b-versatile")

SYSTEM_PROMPT = """You are a data engineering agent onboarding a new raw data source into a \
PySpark pipeline on AWS. You produce a JSON pipeline spec; you never write or run code.

Spec fields: source_name, format (csv|jsonl), columns [{name,type,nullable}], primary_key [..], \
derived [{name,expr}] (Spark SQL using only to_date, year, month, dayofmonth, hour, lower, \
upper, trim, concat, coalesce, round, abs, substring, length, date_format, to_timestamp), \
rules [{type: not_null|range|allowed_values|regex, column, min, max, values, pattern}], \
partition_by [..]. Types: string,int,long,double,boolean,timestamp,date.

Procedure: 1) call profile_dataset. 2) Draft a spec: pick types, mark key columns non-nullable, \
choose a primary_key only if a column is (nearly) unique, add sensible validity rules, derive \
a date column from a timestamp and partition by it. 3) Call validate_spec and read the \
quarantine reasons: dirty rows should be quarantined, but if most rows are quarantined the \
spec is wrong, so fix it and validate again. 4) Call submit_spec with the final spec. \
Finish with a two-sentence summary of your choices."""


def _openai_tools():
    """Groq uses the OpenAI-style function-calling schema."""
    return [{"type": "function",
             "function": {"name": t["name"], "description": t["description"],
                          "parameters": t["input_schema"]}} for t in TOOL_SCHEMAS]


def run_llm_agent(toolbox, client=None, model=DEFAULT_MODEL, max_turns=8):
    """Run the tool-calling loop. `client` is a Groq client (injectable for tests)."""
    if client is None:
        from groq import Groq  # imported lazily so offline mode and tests need no SDK/key
        client = Groq()  # reads GROQ_API_KEY from the environment
    messages = [
        {"role": "system", "content": SYSTEM_PROMPT},
        {"role": "user", "content":
         f"Onboard the source '{toolbox.source_name}' (file: {toolbox.source_path})."},
    ]
    tools = _openai_tools()
    turns, text = 0, ""
    for turns in range(1, max_turns + 1):
        resp = client.chat.completions.create(model=model, messages=messages, tools=tools,
                                              tool_choice="auto", temperature=0, max_tokens=4096)
        msg = resp.choices[0].message
        calls = msg.tool_calls or []
        text = msg.content or text
        if not calls:
            break
        messages.append({"role": "assistant", "content": msg.content or "", "tool_calls": [
            {"id": c.id, "type": "function",
             "function": {"name": c.function.name, "arguments": c.function.arguments}}
            for c in calls]})
        for c in calls:
            try:
                args = json.loads(c.function.arguments or "{}")
                out = toolbox.dispatch(c.function.name, args)
            except json.JSONDecodeError:
                out = json.dumps({"error": "tool arguments were not valid JSON; try again"})
            messages.append({"role": "tool", "tool_call_id": c.id, "content": out})
        if toolbox.submitted:
            break
    return {"mode": "llm", "model": model, "turns": turns, "validations": toolbox.validations,
            "spec": toolbox.submitted, "summary": text}


def run_offline(toolbox):
    """Heuristic baseline: same profile -> validate -> submit path, no LLM."""
    spec = propose_spec(profile(toolbox.source_path), toolbox.source_name)
    toolbox.dispatch("validate_spec", {"spec": spec})
    toolbox.dispatch("submit_spec", {"spec": spec})
    return {"mode": "offline", "model": None, "turns": 0, "validations": toolbox.validations,
            "spec": toolbox.submitted, "summary": "Deterministic heuristic spec."}


def onboard(toolbox, offline=False, client=None, model=DEFAULT_MODEL):
    start = time.perf_counter()
    result = run_offline(toolbox) if offline else run_llm_agent(toolbox, client, model)
    result["seconds"] = round(time.perf_counter() - start, 2)
    return result
