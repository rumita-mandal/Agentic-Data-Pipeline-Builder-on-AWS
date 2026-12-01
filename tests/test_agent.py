import json
from types import SimpleNamespace as NS

from adp.agent import onboard
from adp.heuristics import propose_spec
from adp.profiler import profile
from adp.spec import validate_spec
from adp.toolbox import ToolBox

TRIPS = "data/sample/trips_sample.csv"
ORDERS = "data/sample/orders_sample.jsonl"


def test_heuristic_spec_is_valid_for_both_samples():
    for path, name in [(TRIPS, "trips"), (ORDERS, "orders")]:
        spec = propose_spec(profile(path), name)
        assert validate_spec(spec) == []


def test_heuristic_choices_on_trips():
    spec = propose_spec(profile(TRIPS), "trips")
    types = {c["name"]: c["type"] for c in spec["columns"]}
    assert types["fare_amount"] == "double" and types["pickup_datetime"] == "timestamp"
    assert spec["primary_key"] == ["trip_id"] and spec["partition_by"] == ["pickup_date"]


def test_offline_onboarding_writes_pending_spec(spark, tmp_path):
    tb = ToolBox(ORDERS, "orders", spark, tmp_path / "pending")
    res = onboard(tb, offline=True)
    assert res["spec"] is not None and (tmp_path / "pending" / "orders.json").exists()


class FakeGroq:
    """Scripted stand-in for the Groq client: profile -> validate -> submit -> finish."""

    def __init__(self, source_name):
        self.name, self.calls = source_name, 0
        self.chat = NS(completions=self)

    @staticmethod
    def _reply(content=None, calls=()):
        return NS(choices=[NS(message=NS(content=content, tool_calls=list(calls)))])

    @staticmethod
    def _call(id_, name, args):
        return NS(id=id_, function=NS(name=name, arguments=json.dumps(args)))

    def create(self, **kw):
        self.calls += 1
        assert kw["tools"][0]["type"] == "function" and kw["messages"][0]["role"] == "system"
        if self.calls == 1:
            return self._reply(calls=[self._call("1", "profile_dataset", {})])
        if self.calls == 2:
            tool_msg = kw["messages"][-1]
            assert tool_msg["role"] == "tool" and tool_msg["tool_call_id"] == "1"
            self.spec = propose_spec(json.loads(tool_msg["content"]), self.name)
            return self._reply(calls=[self._call("2", "validate_spec", {"spec": self.spec})])
        if self.calls == 3:
            return self._reply(calls=[self._call("3", "submit_spec", {"spec": self.spec})])
        return self._reply(content="done")


def test_llm_tool_loop_submits_a_spec(spark, tmp_path):
    tb = ToolBox(TRIPS, "trips", spark, tmp_path / "pending")
    res = onboard(tb, client=FakeGroq("trips"))
    assert res["mode"] == "llm" and res["validations"] == 1 and res["turns"] == 3
    assert (tmp_path / "pending" / "trips.json").exists()


def test_llm_bad_tool_arguments_are_reported_not_fatal(spark, tmp_path):
    class BadArgs(FakeGroq):
        def create(self, **kw):
            self.calls += 1
            if self.calls == 1:
                return self._reply(calls=[NS(id="1", function=NS(name="validate_spec", arguments="{oops"))])
            assert "not valid JSON" in kw["messages"][-1]["content"]
            return self._reply(content="giving up")

    tb = ToolBox(TRIPS, "trips", spark, tmp_path / "pending")
    res = onboard(tb, client=BadArgs("trips"))
    assert res["spec"] is None and res["turns"] == 2


def test_submit_rejects_invalid_spec(spark, tmp_path):
    tb = ToolBox(TRIPS, "trips", spark, tmp_path / "pending")
    out = json.loads(tb.dispatch("submit_spec", {"spec": {"source_name": "trips"}}))
    assert out["submitted"] is False and not (tmp_path / "pending" / "trips.json").exists()


def test_submit_rejects_spec_that_quarantines_most_rows(spark, tmp_path):
    spec = propose_spec(profile(TRIPS), "trips")
    spec["rules"].append({"type": "allowed_values", "column": "vendor", "values": ["nope"]})
    tb = ToolBox(TRIPS, "trips", spark, tmp_path / "pending")
    out = json.loads(tb.dispatch("submit_spec", {"spec": spec}))
    assert out["submitted"] is False and "hint" in out["dry_run"]
