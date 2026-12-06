import pytest

from pipeline.quality import RuleEngine
from tests.conftest import NOW

REFS = {"ref_agencies": {"NYPD", "HPD"}}


def engine(rule, **kw):
    return RuleEngine({"row_rules": [rule], **kw}, REFS, now=NOW)


def failed(e):
    return [r["failed"] for r in e.row_results()][0]


def test_not_null_error_quarantines():
    e = engine({"name": "nn", "type": "not_null", "column": "a", "severity": "error"})
    good, bad = e.check_rows([{"a": 1}, {"a": None}])
    assert len(good) == 1 and bad[0][1] == ["nn"] and failed(e) == 1


def test_warn_severity_counts_but_keeps_row():
    e = engine({"name": "nn", "type": "not_null", "column": "a", "severity": "warn"})
    good, bad = e.check_rows([{"a": None}])
    assert len(good) == 1 and not bad and failed(e) == 1


def test_unique_across_pages():
    e = engine({"name": "u", "type": "unique", "column": "k"})
    e.check_rows([{"k": 1}, {"k": 2}])
    _, bad = e.check_rows([{"k": 2}])
    assert len(bad) == 1


def test_range_regex_allowed_reference():
    rules = [
        {"name": "r", "type": "range", "column": "x", "min": 0, "max": 10},
        {"name": "z", "type": "regex", "column": "zip", "pattern": r"^\d{5}$"},
        {"name": "b", "type": "allowed_values", "column": "b", "values": ["A"]},
        {"name": "ref", "type": "reference", "column": "agency", "ref_table": "ref_agencies"},
    ]
    e = RuleEngine({"row_rules": rules}, REFS, now=NOW)
    good, bad = e.check_rows([
        {"x": 5, "zip": "10001", "b": "A", "agency": "NYPD"},
        {"x": 11, "zip": "1234", "b": "C", "agency": "XYZ"},
        {"x": None, "zip": None, "b": "A", "agency": None},  # nulls are not range/regex failures
    ])
    assert len(good) == 2
    assert sorted(bad[0][1]) == ["b", "r", "ref", "z"]


def test_column_order_and_not_future():
    rules = [{"name": "o", "type": "column_order", "lower": "c", "upper": "d"},
             {"name": "f", "type": "not_future", "column": "c", "tolerance_hours": 24}]
    e = RuleEngine({"row_rules": rules}, REFS, now=NOW)
    _, bad = e.check_rows([
        {"c": "2026-11-28T10:00:00", "d": "2026-11-27T10:00:00"},
        {"c": "2030-01-01T00:00:00", "d": None},
        {"c": "2026-11-28T10:00:00", "d": "2026-11-28T11:00:00"},
    ])
    assert [errs for _, errs in bad] == [["o"], ["f"]]


def test_schema_drift_and_freshness():
    e = RuleEngine({"dataset_rules": [
        {"name": "s", "type": "schema", "required_columns": ["a", "b"], "optional_columns": ["c"]},
        {"name": "fresh", "type": "freshness", "column": "created_date", "max_age_hours": 72},
    ]}, REFS, now=NOW)
    e.observe_raw_columns([{"a": 1, "c": 2, "new": 3}])
    e.check_rows([{"created_date": "2026-11-29T12:00:00"}])
    res = {r["rule"]: r for r in e.dataset_results()}
    assert res["s"]["detail"] == {"new_columns": ["new"], "missing_columns": ["b"]}
    assert res["fresh"]["passed"] and res["fresh"]["detail"]["age_hours"] == 24.0


def test_unknown_rule_type_rejected():
    with pytest.raises(ValueError):
        engine({"name": "x", "type": "nope", "column": "a"})


def test_project_rules_file_is_valid(rules):
    RuleEngine(rules, REFS, now=NOW)  # every rule type in config/rules.yaml is known


def test_schema_check_skipped_on_tiny_batch():
    e = RuleEngine({"dataset_rules": [
        {"name": "s", "type": "schema", "min_rows": 10, "required_columns": ["a", "b"]}]}, REFS, now=NOW)
    e.observe_raw_columns([{"a": 1}])
    res = e.dataset_results()[0]
    assert res["passed"] and "missing_columns" not in res["detail"]
    e.observe_raw_columns([{"a": 1, "zzz": 2}])
    assert e.dataset_results()[0]["detail"]["new_columns"] == ["zzz"]  # new columns always reported
