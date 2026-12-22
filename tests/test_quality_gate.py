from datetime import date
from decimal import Decimal

import pytest

from lakehouse import quality_gate

COLS = "claim_id string, claim_amount decimal(12,2), claim_date date, claim_date_invalid boolean, is_orphan boolean, status string"
GOOD = ("CL1", Decimal("10.00"), date(2026, 1, 1), False, False, "Paid")
AS_OF = date(2026, 6, 1)


def reasons(spark, *rows):
    trusted, held = quality_gate.apply_gate(spark.createDataFrame(list(rows), COLS), AS_OF)
    return {r["claim_id"] for r in trusted.collect()}, {r["claim_id"]: r["failed_rules"] for r in held.collect()}


def test_good_claim_is_trusted(spark):
    assert reasons(spark, GOOD) == ({"CL1"}, {})


@pytest.mark.parametrize("change, rule", [
    ({1: None}, "missing_amount"),
    ({1: Decimal("-5.00")}, "negative_amount"),
    ({2: None, 3: True}, "invalid_claim_date"),
    ({2: date(2026, 6, 2)}, "future_claim_date"),
    ({4: True}, "unknown_policy"),
    ({5: None}, "missing_status"),
])
def test_each_rule_holds_the_claim_back(spark, change, rule):
    row = tuple(change.get(i, v) for i, v in enumerate(GOOD))
    assert reasons(spark, row) == (set(), {"CL1": [rule]})


def test_claim_on_the_run_date_is_not_in_the_future(spark):
    assert reasons(spark, GOOD[:2] + (AS_OF,) + GOOD[3:])[0] == {"CL1"}


def test_all_reasons_are_kept_and_no_claim_is_lost(spark):
    bad = ("CL2", Decimal("-5.00"), date(2026, 1, 1), False, True, "Paid")
    trusted, held = reasons(spark, GOOD, bad)
    assert trusted == {"CL1"} and held == {"CL2": ["negative_amount", "unknown_policy"]}


def test_enforce_stops_a_bad_run():
    quality_gate.enforce(100, 10, max_share=0.10)
    with pytest.raises(quality_gate.QualityGateError):
        quality_gate.enforce(100, 11, max_share=0.10)
    with pytest.raises(quality_gate.QualityGateError):
        quality_gate.enforce(0, 0)
