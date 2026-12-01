from adp.profiler import infer_type, profile


def test_infer_types():
    assert infer_type(["1", "2", "3"]) == "long"
    assert infer_type(["1.5", "2", "3.25"]) == "double"
    assert infer_type(["2025-01-01", "2025-02-01"]) == "date"
    assert infer_type(["2025-01-01 10:00:00", "2025-01-02T11:30:00"]) == "timestamp"
    assert infer_type(["true", "false"]) == "boolean"
    assert infer_type(["a", "b"]) == "string"


def test_inference_tolerates_a_few_dirty_values():
    assert infer_type(["1.0"] * 19 + ["oops"]) == "double"


def test_profile_csv(tmp_path):
    p = tmp_path / "x.csv"
    p.write_text("id,amt\n1,2.5\n2,\n3,4.0\n")
    prof = profile(str(p))
    cols = {c["name"]: c for c in prof["columns"]}
    assert prof["format"] == "csv" and prof["sampled_rows"] == 3
    assert cols["id"]["type"] == "long" and cols["amt"]["type"] == "double"
    assert cols["amt"]["null_ratio"] == round(1 / 3, 4)
    assert cols["amt"]["min"] == 2.5 and cols["amt"]["max"] == 4.0
