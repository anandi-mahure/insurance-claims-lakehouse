"""Score the analyst on fixed sets of questions with known right answers.

questions.json is the set the prompt was improved against. holdout.json was
written before the prompt changed, so it is the score that counts.

A question passes only if the metric, every filter and the grouping are all
right. Questions the data cannot answer pass only if the analyst refuses.

    python eval/run_eval.py --baseline-only
    python eval/run_eval.py --min-score 0.8
"""

import argparse
import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from analyst import metrics, planner  # noqa: E402

SETS = ("questions", "holdout")


def load(name: str) -> list[dict]:
    return json.loads((Path(__file__).parent / f"{name}.json").read_text())


def score(plan_with, questions: list[dict]) -> dict:
    results = []
    for case in questions:
        expected = {k: case[k] for k in ("metric", "filters", "group_by")}
        try:
            got = metrics.validate(plan_with(case["question"]))
        except metrics.PlanError as error:
            # an invalid plan is refused by the analyst, so it counts as a refusal
            got = {"metric": None, "filters": {}, "group_by": None, "note": str(error)}
        ok = all(got[k] == expected[k] for k in expected)
        results.append({"question": case["question"], "expected": expected, "got": got, "pass": ok})
    can = [r for r in results if r["expected"]["metric"]]
    cannot = [r for r in results if not r["expected"]["metric"]]
    return {
        "passed": sum(r["pass"] for r in results), "total": len(results),
        "answerable": [sum(r["pass"] for r in can), len(can)],
        "should_refuse": [sum(r["pass"] for r in cannot), len(cannot)],
        "results": results,
    }


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--baseline-only", action="store_true")
    ap.add_argument("--min-score", type=float, default=0.0)
    ap.add_argument("--out", type=Path, default=Path("eval_results.json"))
    args = ap.parse_args()

    planners = {"keyword rules": planner.keyword_plan}
    if not args.baseline_only:
        planners["language model"] = planner.llm_plan
    scores = {name: {who: score(plan_with, load(name)) for who, plan_with in planners.items()} for name in SETS}
    args.out.write_text(json.dumps(scores, indent=2))

    print("| Question set | Planner | Passed | Answerable | Correctly refused |\n| --- | --- | --- | --- | --- |")
    for name, by_planner in scores.items():
        for who, s in by_planner.items():
            print(f"| {name} | {who} | {s['passed']}/{s['total']} | {s['answerable'][0]}/{s['answerable'][1]} "
                  f"| {s['should_refuse'][0]}/{s['should_refuse'][1]} |")
    for name, by_planner in scores.items():
        for who, s in by_planner.items():
            for r in s["results"]:
                if not r["pass"]:
                    print(f"\n- {name}, {who} missed: {r['question']}\n  - expected {r['expected']}\n  - got {r['got']}")

    final = list(scores["holdout"].values())[-1]
    if final["passed"] / final["total"] < args.min_score:
        sys.exit(f"holdout score is below {args.min_score:.0%}")


if __name__ == "__main__":
    main()
