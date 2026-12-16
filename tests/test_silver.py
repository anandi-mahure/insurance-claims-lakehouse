"""Week 2 tests. They fail until you implement silver.py.

Each test builds a tiny DataFrame by hand, so you can see exactly what
goes in and what must come out.
"""

from datetime import date
from decimal import Decimal

from lakehouse import silver

CLAIM_COLS = ["claim_id", "policy_id", "claim_date", "reported_date",
              "claim_type", "claim_amount", "status", "updated_at"]


def claims(spark, rows):
    return spark.createDataFrame(rows, CLAIM_COLS)


def test_clean_claim_status(spark):
    df = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "  paid ", "2026-01-02 10:00:00"),
        ("CL2", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "approved", "2026-01-02 10:00:00"),
        ("CL3", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
        ("CL4", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "   ", "2026-01-02 10:00:00"),
    ])
    out = {r["claim_id"]: r["status"] for r in silver.clean_claim_status(df).collect()}
    assert out == {"CL1": "Paid", "CL2": "Approved", "CL3": "Open", "CL4": None}


def test_parse_claim_dates(spark):
    df = claims(spark, [
        ("CL1", "P1", "2026-01-15", "2026-01-20", "Fire", 10.0, "Open", "2026-01-20 10:00:00"),
        ("CL2", "P1", "31/02/2026", "2026-01-20", "Fire", 10.0, "Open", "2026-01-20 10:00:00"),
        ("CL3", "P1", "not a date", "2026-01-20", "Fire", 10.0, "Open", "2026-01-20 10:00:00"),
    ])
    out = {r["claim_id"]: r for r in silver.parse_claim_dates(df).collect()}
    assert out["CL1"]["claim_date"] == date(2026, 1, 15)
    assert out["CL1"]["claim_date_invalid"] is False
    assert out["CL2"]["claim_date"] is None and out["CL2"]["claim_date_invalid"] is True
    assert out["CL3"]["claim_date"] is None and out["CL3"]["claim_date_invalid"] is True
    assert out["CL1"]["reported_date"] == date(2026, 1, 20)


def test_cast_claim_amount_keeps_nulls_and_negatives(spark):
    df = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 1234.5, "Open", "2026-01-02 10:00:00"),
        ("CL2", "P1", "2026-01-01", "2026-01-02", "Fire", None, "Open", "2026-01-02 10:00:00"),
        ("CL3", "P1", "2026-01-01", "2026-01-02", "Fire", -50.0, "Open", "2026-01-02 10:00:00"),
    ])
    result = silver.cast_claim_amount(df)
    assert dict(result.dtypes)["claim_amount"] == "decimal(12,2)"
    out = {r["claim_id"]: r["claim_amount"] for r in result.collect()}
    assert out == {"CL1": Decimal("1234.50"), "CL2": None, "CL3": Decimal("-50.00")}


def test_dedupe_latest_keeps_most_recent(spark):
    df = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Paid", "2026-02-10 09:00:00"),
        ("CL2", "P2", "2026-01-01", "2026-01-02", "Theft", 20.0, "Open", "2026-01-03 10:00:00"),
    ])
    result = silver.dedupe_latest(df, key="claim_id", order_col="updated_at")
    out = {r["claim_id"]: r["status"] for r in result.collect()}
    assert out == {"CL1": "Paid", "CL2": "Open"}
    assert result.columns == CLAIM_COLS, "drop your helper column"


def test_dedupe_latest_keeps_one_row_on_a_tie(spark):
    """Two rows with the same updated_at: rank would keep both, row_number keeps one."""
    df = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Paid", "2026-01-02 10:00:00"),
    ])
    assert silver.dedupe_latest(df, key="claim_id", order_col="updated_at").count() == 1


def test_find_orphan_claims(spark):
    c = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
        ("CL2", "P999", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
    ])
    p = spark.createDataFrame([("P1", "C1")], ["policy_id", "customer_id"])
    result = silver.find_orphan_claims(c, p)
    assert [r["claim_id"] for r in result.collect()] == ["CL2"]
    assert result.columns == CLAIM_COLS


def test_flag_orphans_keeps_every_row(spark):
    c = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
        ("CL2", "P999", "2026-01-01", "2026-01-02", "Fire", 10.0, "Open", "2026-01-02 10:00:00"),
    ])
    # P1 appears twice in policies (two versions). Row count must still stay 2.
    p = spark.createDataFrame([("P1", "C1"), ("P1", "C1")], ["policy_id", "customer_id"])
    result = silver.flag_orphans(c, p)
    out = {r["claim_id"]: r["is_orphan"] for r in result.collect()}
    assert out == {"CL1": False, "CL2": True}
    assert result.count() == 2


def test_build_silver_claims_end_to_end(spark):
    c = claims(spark, [
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 100.0, " open", "2026-01-02 10:00:00"),
        ("CL1", "P1", "2026-01-01", "2026-01-02", "Fire", 100.0, "paid ", "2026-03-01 10:00:00"),
        ("CL2", "P999", "bad", "2026-01-02", "Theft", None, "Open", "2026-01-02 10:00:00"),
    ])
    p = spark.createDataFrame([("P1", "C1")], ["policy_id", "customer_id"])
    out = {r["claim_id"]: r for r in silver.build_silver_claims(c, p).collect()}
    assert len(out) == 2
    assert out["CL1"]["status"] == "Paid"
    assert out["CL1"]["is_orphan"] is False
    assert out["CL2"]["is_orphan"] is True
    assert out["CL2"]["claim_date_invalid"] is True
    assert out["CL2"]["claim_amount"] is None
