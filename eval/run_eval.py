"""Score the analyst on a fixed set of questions with known right answers.

A question passes only if the metric, every filter and the grouping are all
right. Questions the data cannot answer pass only if the analyst refuses.

    python eval/run_eval.py --baseline-only
    GITHUB_TOKEN=... python eval/run_eval.py --min-score 0.8
"""

import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "src"))

from analyst import metrics, planner  # noqa: E402

QUESTIONS = json.loads((Path(__file__).parent / "questions.json").read_text())


def score(plan_with, pause: float = 0) -> dict:
    results = []
    for case in QUESTIONS:
        expected = {k: case[k] for k in ("metric", "filters", "group_by")}
        try:
            got = metrics.validate(plan_with(case["question"]))
        except metrics.PlanError as error:
            # an invalid plan is refused by the analyst, so it counts as a refusal
            got = {"metric": None, "filters": {}, "group_by": None, "note": str(error)}
        ok = all(got[k] == expected[k] for k in expected)
        results.append({"question": case["question"], "expected": expected, "got": got, "pass": ok})
        time.sleep(pause)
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

    scores = {"keyword rules": score(planner.keyword_plan)}
    if not args.baseline_only:
        scores["language model"] = score(planner.llm_plan, pause=5)  # stay under the free rate limit
    args.out.write_text(json.dumps(scores, indent=2))

    print("| Planner | Passed | Answerable | Correctly refused |\n| --- | --- | --- | --- |")
    for name, s in scores.items():
        print(f"| {name} | {s['passed']}/{s['total']} | {s['answerable'][0]}/{s['answerable'][1]} "
              f"| {s['should_refuse'][0]}/{s['should_refuse'][1]} |")
    for name, s in scores.items():
        for r in s["results"]:
            if not r["pass"]:
                print(f"\n- {name} missed: {r['question']}\n  - expected {r['expected']}\n  - got {r['got']}")

    final = list(scores.values())[-1]
    if final["passed"] / final["total"] < args.min_score:
        sys.exit(f"score is below {args.min_score:.0%}")


if __name__ == "__main__":
    main()
