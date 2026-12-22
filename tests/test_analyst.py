import json
from pathlib import Path

import duckdb
import pytest

from analyst import ask, metrics, planner


@pytest.fixture()
def con():
    c = duckdb.connect()
    c.execute("create table dim_customers as select 'C1' customer_id, 'North' region")
    c.execute("create table dim_policies as select * from (values ('P1-1','Motor'),('P2-1','Home')) t(policy_key, product)")
    c.execute("""create table fct_claims as select * from (values
        ('CL1','P1-1','C1', date '2025-01-01','Theft','Paid',100.0,80.0,2),
        ('CL2','P1-1','C1', date '2026-01-01','Theft','Open',300.0,0.0,4),
        ('CL3','P2-1','C1', date '2026-02-01','Fire','Open',50.0,0.0,6)
        ) t(claim_id,policy_key,customer_id,claim_date,claim_type,claim_status,claim_amount,paid_amount,days_to_report)""")
    c.execute("create table claims_quarantine as select 'CL9' claim_id")
    return c


def plan(metric, filters=None, group_by=None):
    return lambda question: {"metric": metric, "filters": filters or {}, "group_by": group_by}


def test_answer_has_value_count_and_held_back(con):
    r = ask.answer(con, "q", plan("total_claimed", {"product": "Motor"}))
    assert [tuple(map(float, row)) for row in r["rows"]] == [(400.0, 2.0)]
    assert r["held_back"] == 1


def test_group_by_and_year_filter(con):
    r = ask.answer(con, "q", plan("claim_count", {"year": "2026"}, "product"))
    assert sorted(r["rows"]) == [("Home", 1, 1), ("Motor", 1, 1)]


def test_refuses_when_the_model_says_it_cannot_answer(con):
    assert ask.answer(con, "q", plan(None))["answered"] is False


@pytest.mark.parametrize("bad", [
    {"metric": "profit"},
    {"metric": "claim_count", "group_by": "handler"},
    {"metric": "claim_count", "filters": {"product": "Pets"}},
    {"metric": "claim_count", "filters": {"product": "Motor' or 1=1 --"}},
    {"metric": "claim_count", "filters": {"year": "2026; drop table fct_claims"}},
])
def test_anything_off_the_list_is_refused(con, bad):
    with pytest.raises(metrics.PlanError):
        metrics.validate(bad)
    assert ask.answer(con, "q", lambda _: bad)["answered"] is False


def test_null_filter_means_no_filter():
    plan = metrics.validate({"metric": "claim_count", "filters": {"product": None}, "group_by": "year"})
    assert plan["filters"] == {}


def test_prompt_examples_are_not_in_the_evaluation():
    folder = Path(__file__).parents[1] / "eval"
    asked = {c["question"].lower() for f in ("questions", "holdout") for c in json.loads((folder / f"{f}.json").read_text())}
    assert not asked & {question.lower() for question, _ in planner.EXAMPLES}


def test_every_expected_answer_is_a_valid_plan():
    folder = Path(__file__).parents[1] / "eval"
    for name in ("questions", "holdout"):
        for case in json.loads((folder / f"{name}.json").read_text()):
            metrics.validate({k: case[k] for k in ("metric", "filters", "group_by")})


@pytest.mark.parametrize("plan", [
    {"metric": ["claim_count"]},
    {"metric": "claim_count", "group_by": ["product", "region"]},
    {"metric": "claim_count", "filters": ["product"]},
    {"metric": "claim_count", "filters": {"product": ["Home", "Motor"]}},
    {"metric": "claim_count", "filters": {"year": [2025]}},
])
def test_odd_shapes_from_the_model_are_refused_not_crashed(plan):
    with pytest.raises(metrics.PlanError):
        metrics.validate(plan)
