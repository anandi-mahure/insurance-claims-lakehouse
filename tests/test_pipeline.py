"""One run from raw files to the gate, checked against what the generator injected."""

import sys
from datetime import date
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "data_generator"))

import generate_data  # noqa: E402

from lakehouse import pipeline  # noqa: E402


def test_gate_finds_exactly_the_injected_defects(spark, tmp_path):
    raw, out = tmp_path / "raw", tmp_path / "silver"
    injected = generate_data.full_load(raw, n_customers=1500, seed=7)["defects_injected"]
    report = pipeline.run(spark, raw, out, as_of=date(2026, 12, 7))

    assert report["raw_claims"] - report["silver_claims"] == injected["duplicate_claim"]
    assert report["trusted_claims"] + report["quarantined_claims"] == report["silver_claims"]
    expected = {
        "missing_amount": injected["null_claim_amount"],
        "negative_amount": injected["negative_claim_amount"],
        "future_claim_date": injected["future_claim_date"],
        "invalid_claim_date": injected["invalid_date_string"],
        "unknown_policy": injected["orphan_claim"],
    }
    assert report["quarantine_reasons"] == {k: v for k, v in expected.items() if v}
