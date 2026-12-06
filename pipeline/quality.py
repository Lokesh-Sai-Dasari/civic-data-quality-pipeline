"""Declarative data-quality rules engine.

Rules live in config/rules.yaml. Row rules decide whether a row is loaded or
quarantined; dataset rules (freshness, schema drift) describe the batch.
"""
import re
from collections import defaultdict
from datetime import datetime, timedelta
from pathlib import Path

import yaml


def load_rules(path: Path) -> dict:
    with open(path, encoding="utf-8") as fh:
        return yaml.safe_load(fh)


def _not_null(rule, row, ctx):
    return row.get(rule["column"]) is not None


def _unique(rule, row, ctx):
    value = row.get(rule["column"])
    if value is None:
        return True  # nulls are the not_null rule's job
    seen = ctx["seen"].setdefault(rule["name"], set())
    if value in seen:
        return False
    seen.add(value)
    return True


def _range(rule, row, ctx):
    value = row.get(rule["column"])
    return value is None or rule["min"] <= value <= rule["max"]


def _regex(rule, row, ctx):
    value = row.get(rule["column"])
    return value is None or re.fullmatch(rule["pattern"], str(value)) is not None


def _allowed_values(rule, row, ctx):
    value = row.get(rule["column"])
    return value is not None and value in rule["values"]


def _reference(rule, row, ctx):
    value = row.get(rule["column"])
    return value is None or value in ctx["refs"].get(rule["ref_table"], set())


def _column_order(rule, row, ctx):
    lo, hi = row.get(rule["lower"]), row.get(rule["upper"])
    return lo is None or hi is None or hi >= lo


def _not_future(rule, row, ctx):
    value = row.get(rule["column"])
    limit = ctx["now"] + timedelta(hours=rule.get("tolerance_hours", 0))
    return value is None or datetime.fromisoformat(value) <= limit


CHECKS = {
    "not_null": _not_null, "unique": _unique, "range": _range, "regex": _regex,
    "allowed_values": _allowed_values, "reference": _reference,
    "column_order": _column_order, "not_future": _not_future,
}


class RuleEngine:
    def __init__(self, rules: dict, refs: dict[str, set] | None = None, now: datetime | None = None):
        self.row_rules = rules.get("row_rules", [])
        self.dataset_rules = rules.get("dataset_rules", [])
        for rule in self.row_rules:
            if rule["type"] not in CHECKS:
                raise ValueError(f"unknown rule type {rule['type']!r} in {rule['name']}")
        self.ctx = {"seen": {}, "refs": refs or {}, "now": now or datetime.now()}
        self.stats = defaultdict(lambda: {"checked": 0, "failed": 0})
        self.raw_columns: set[str] = set()
        self.raw_rows = 0
        self.max_created: str | None = None

    def check_rows(self, rows: list[dict]):
        """Return (good_rows, quarantined) where quarantined = [(row, [error rule names])]."""
        good, bad = [], []
        for row in rows:
            errors = []
            for rule in self.row_rules:
                stat = self.stats[rule["name"]]
                stat["checked"] += 1
                if not CHECKS[rule["type"]](rule, row, self.ctx):
                    stat["failed"] += 1
                    if rule.get("severity", "error") == "error":
                        errors.append(rule["name"])
            created = row.get("created_date")
            if created and (self.max_created is None or created > self.max_created):
                self.max_created = created
            (bad.append((row, errors)) if errors else good.append(row))
        return good, bad

    def observe_raw_columns(self, raw_records: list[dict]):
        self.raw_rows += len(raw_records)
        for rec in raw_records:
            self.raw_columns.update(rec.keys())

    def dataset_results(self) -> list[dict]:
        out = []
        for rule in self.dataset_rules:
            if rule["type"] == "schema":
                required = set(rule["required_columns"])
                known = required | set(rule.get("optional_columns", []))
                added = sorted(self.raw_columns - known)
                detail = {"new_columns": added}
                # Socrata omits null fields per record, so a tiny batch can look like
                # required columns went missing: only judge "missing" on big enough batches.
                if self.raw_rows >= rule.get("min_rows", 0):
                    detail["missing_columns"] = sorted(required - self.raw_columns)
                else:
                    detail["missing_columns_skipped"] = f"{self.raw_rows} rows < min_rows"
                out.append({"rule": rule["name"],
                            "passed": not added and not detail.get("missing_columns"),
                            "detail": detail})
            elif rule["type"] == "freshness":
                if self.max_created is None:
                    out.append({"rule": rule["name"], "passed": False,
                                "detail": {"reason": "no rows in batch"}})
                    continue
                age = (self.ctx["now"] - datetime.fromisoformat(self.max_created)).total_seconds() / 3600
                out.append({"rule": rule["name"], "passed": age <= rule["max_age_hours"],
                            "detail": {"newest_record": self.max_created,
                                       "age_hours": round(age, 1),
                                       "max_age_hours": rule["max_age_hours"]}})
            else:
                raise ValueError(f"unknown dataset rule type {rule['type']!r}")
        return out

    def row_results(self) -> list[dict]:
        out = []
        for rule in self.row_rules:
            s = self.stats[rule["name"]]
            share = s["failed"] / s["checked"] if s["checked"] else 0.0
            out.append({"rule": rule["name"], "type": rule["type"],
                        "severity": rule.get("severity", "error"), "checked": s["checked"],
                        "failed": s["failed"], "failed_share": round(share, 6)})
        return out
