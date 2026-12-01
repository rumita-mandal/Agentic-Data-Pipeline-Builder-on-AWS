from adp.spec import check_expr, validate_spec

GOOD = {"source_name": "t", "format": "csv",
        "columns": [{"name": "id", "type": "string"}, {"name": "ts", "type": "timestamp"}],
        "derived": [{"name": "d", "expr": "to_date(ts)"}],
        "rules": [{"type": "not_null", "column": "id"}],
        "primary_key": ["id"], "partition_by": ["d"]}


def test_valid_spec_has_no_errors():
    assert validate_spec(GOOD) == []


def test_unknown_column_and_bad_type_are_reported():
    bad = {**GOOD, "columns": [{"name": "id", "type": "uuid"}], "primary_key": ["nope"]}
    errs = " ".join(validate_spec(bad))
    assert "type must be one of" in errs and "primary_key" in errs


def test_dangerous_functions_are_rejected():
    assert check_expr("reflect('java.lang.Runtime','exec','x')")
    assert check_expr("to_date(ts); drop table x")
    assert check_expr("to_date(ts)") == []


def test_derived_with_unsafe_function_fails_validation():
    bad = {**GOOD, "derived": [{"name": "d", "expr": "java_method('a','b')"}]}
    assert any("not allowed" in e for e in validate_spec(bad))
