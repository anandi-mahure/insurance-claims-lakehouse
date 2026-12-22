"""What the analyst is allowed to answer, and the SQL behind each answer.

The language model never writes SQL and never produces a number. It picks a
metric, filters and a grouping from the lists here. Anything not on the lists
is refused.
"""

METRICS = {
    "claim_count": ("Number of claims", "count(*)"),
    "total_claimed": ("Total amount claimed, in pounds", "round(sum(f.claim_amount), 2)"),
    "average_claim": ("Average amount claimed, in pounds", "round(avg(f.claim_amount), 2)"),
    "largest_claim": ("Largest single claim, in pounds", "max(f.claim_amount)"),
    "total_paid": ("Total paid out to customers, in pounds", "round(sum(f.paid_amount), 2)"),
    "average_days_to_report": ("Average days between the claim date and it being reported",
                               "round(avg(f.days_to_report), 1)"),
}

# dimension -> (column, allowed values or None for a number)
DIMENSIONS = {
    "product": ("p.product", ["Motor", "Home", "Health", "Travel"]),
    "region": ("c.region", ["North", "South", "East", "West", "Central"]),
    "claim_status": ("f.claim_status", ["Open", "Approved", "Rejected", "Paid"]),
    "claim_type": ("f.claim_type", ["Collision", "Theft", "Windscreen", "Flood", "Fire", "Burglary",
                                    "Inpatient", "Outpatient", "Dental", "Cancellation",
                                    "Lost baggage", "Medical abroad"]),
    "year": ("year(f.claim_date)", None),
}

FROM = """from fct_claims f
join dim_policies p on f.policy_key = p.policy_key
join dim_customers c on f.customer_id = c.customer_id"""


class PlanError(ValueError):
    """The plan asks for something that is not on the lists."""


def validate(plan: dict) -> dict:
    """Return a clean plan, or raise PlanError."""
    metric = plan.get("metric")
    if metric is None:
        return {"metric": None, "filters": {}, "group_by": None}
    # a model can send any shape of JSON, so check types before looking anything up
    if not isinstance(metric, str) or metric not in METRICS:
        raise PlanError(f"unknown metric: {metric}")

    group_by = plan.get("group_by")
    if group_by is not None and (not isinstance(group_by, str) or group_by not in DIMENSIONS):
        raise PlanError(f"cannot group by: {group_by}")

    asked = plan.get("filters") or {}
    if not isinstance(asked, dict):
        raise PlanError(f"filters must be an object, got {asked!r}")
    filters = {}
    for name, value in asked.items():
        if value is None:  # models often write null for "no filter"
            continue
        if name not in DIMENSIONS:
            raise PlanError(f"cannot filter by: {name}")
        allowed = DIMENSIONS[name][1]
        if allowed is None:
            try:
                value = int(value)
            except (TypeError, ValueError):
                raise PlanError(f"{name} must be a number, got {value!r}") from None
        elif value not in allowed:
            raise PlanError(f"unknown {name}: {value}")
        filters[name] = value
    return {"metric": metric, "filters": filters, "group_by": group_by}


def to_sql(plan: dict) -> tuple[str, list]:
    """Build the query from a validated plan. Values are bound, never pasted in."""
    select = METRICS[plan["metric"]][1]
    where, params = [], []
    for name, value in plan["filters"].items():
        where.append(f"{DIMENSIONS[name][0]} = ?")
        params.append(value)
    sql = f"{FROM}\n" + (f"where {' and '.join(where)}\n" if where else "")
    if plan["group_by"]:
        column = DIMENSIONS[plan["group_by"]][0]
        return f"select {column} as {plan['group_by']}, {select} as value, count(*) as claims\n{sql}group by 1\norder by 2 desc", params
    return f"select {select} as value, count(*) as claims\n{sql}".strip(), params
