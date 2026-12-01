import json

from pyspark.sql import functions as F

from adp.engine import run_pipeline

CSV = """id,amount,ts,status
a1,10.5,2025-01-01 10:00:00,ok
a2,-3,2025-01-01 11:00:00,ok
a3,,2025-01-02 09:00:00,ok
a4,7,not-a-date,ok
a5,5,2025-01-02 10:00:00,weird
a1,10.5,2025-01-01 10:00:00,ok
a6,8,2025-01-03 10:00:00,ok
"""

SPEC = {
    "source_name": "demo", "format": "csv",
    "columns": [{"name": "id", "type": "string", "nullable": False},
                {"name": "amount", "type": "double", "nullable": False},
                {"name": "ts", "type": "timestamp"},
                {"name": "status", "type": "string"}],
    "primary_key": ["id"],
    "derived": [{"name": "day", "expr": "to_date(ts)"}],
    "rules": [{"type": "range", "column": "amount", "min": 0},
              {"type": "allowed_values", "column": "status", "values": ["ok"]}],
    "partition_by": ["day"],
}


def _run(spark, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text(CSV)
    return run_pipeline(spark, SPEC, str(src), tmp_path / "out")


def test_counts_reconcile_and_reasons_are_exact(spark, tmp_path):
    r = _run(spark, tmp_path)
    assert r["input_rows"] == 7
    assert r["curated_rows"] == 2           # a1 (first copy) and a6
    assert r["quarantined_rows"] == 5
    assert r["curated_rows"] + r["quarantined_rows"] == r["input_rows"]
    assert r["quarantine_reasons"] == {
        "cast_failed:ts": 1, "duplicate:id": 1, "not_allowed:status": 1,
        "null:amount": 1, "range:amount": 1}


def test_curated_output_is_typed_partitioned_parquet(spark, tmp_path):
    _run(spark, tmp_path)
    df = spark.read.parquet(str(tmp_path / "out" / "curated" / "demo"))
    assert dict(df.dtypes)["amount"] == "double" and dict(df.dtypes)["day"] == "date"
    assert sorted(r["id"] for r in df.collect()) == ["a1", "a6"]
    assert any(p.name.startswith("day=") for p in (tmp_path / "out" / "curated" / "demo").iterdir())


def test_quarantine_keeps_raw_values_and_reasons(spark, tmp_path):
    _run(spark, tmp_path)
    q = spark.read.json(str(tmp_path / "out" / "quarantine" / "demo"))
    row = q.where(F.col("id") == "a4").collect()[0]
    assert row["ts"] == "not-a-date" and row["_reasons"] == "cast_failed:ts"
    assert q.count() == 5


def test_bad_row_does_not_steal_the_key_from_a_good_duplicate(spark, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("id,amount,ts,status\nx,-1,2025-01-01 10:00:00,ok\nx,5,2025-01-01 10:00:00,ok\n")
    r = run_pipeline(spark, SPEC, str(src), tmp_path / "out")
    assert r["curated_rows"] == 1 and r["quarantine_reasons"] == {"range:amount": 1}


def test_all_clean_input_writes_no_quarantine(spark, tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("id,amount,ts,status\nx,1,2025-01-01 10:00:00,ok\n")
    r = run_pipeline(spark, SPEC, str(src), tmp_path / "out")
    assert r["quarantined_rows"] == 0 and not (tmp_path / "out" / "quarantine").exists()


def test_report_file_is_written(spark, tmp_path):
    _run(spark, tmp_path)
    rep = json.loads((tmp_path / "out" / "report_demo.json").read_text())
    assert rep["reconciled"] is True
