"""Ask a question of the gold layer.

    GITHUB_TOKEN=... python -m analyst.ask "Which product has the highest average claim?"

Every answer comes with the SQL, the number of claims behind it and the
number the quality gate held back, so it can be checked.
"""

import argparse

import duckdb

from analyst import metrics, planner

REFUSAL = "I can't answer that from the claims data."


def answer(con: duckdb.DuckDBPyConnection, question: str, plan_with=planner.llm_plan) -> dict:
    try:
        plan = metrics.validate(plan_with(question))
    except metrics.PlanError as error:
        return {"answered": False, "text": f"{REFUSAL} ({error})", "plan": None}
    if plan["metric"] is None:
        return {"answered": False, "text": REFUSAL, "plan": plan}

    sql, params = metrics.to_sql(plan)
    return {
        "answered": True,
        "measure": metrics.METRICS[plan["metric"]][0],
        "plan": plan,
        "rows": con.execute(sql, params).fetchall(),
        "sql": sql,
        "params": params,
        "held_back": con.execute("select count(*) from claims_quarantine").fetchone()[0],
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("question")
    ap.add_argument("--db", default="data/gold.duckdb")
    ap.add_argument("--baseline", action="store_true", help="use keyword rules, no language model")
    args = ap.parse_args()

    con = duckdb.connect(args.db, read_only=True)
    result = answer(con, args.question, planner.keyword_plan if args.baseline else planner.llm_plan)
    if not result["answered"]:
        print(result["text"])
        return
    print(result["measure"])
    for row in result["rows"]:
        *group, value, claims = row
        print("  ", *group, f"{value:,}" if value is not None else "no claims", f"({claims:,} claims)")
    print(f"\nHeld back by the quality gate and not counted: {result['held_back']}")
    print(f"\n{result['sql']}\nvalues: {result['params']}")


if __name__ == "__main__":
    main()
