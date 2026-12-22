"""MERGE tests need the Delta Lake package, which Spark downloads on first use.

They run in GitHub Actions. Locally: DELTA_TESTS=1 pytest tests/test_merge.py
"""

import os

import pytest

from lakehouse import silver

pytestmark = pytest.mark.skipif(os.environ.get("DELTA_TESTS") != "1", reason="set DELTA_TESTS=1 to run")

COLS = ["claim_id", "status", "updated_at"]


@pytest.fixture()
def table(spark):
    spark.sql("drop table if exists silver_claims_test")
    yield "silver_claims_test"
    spark.sql("drop table if exists silver_claims_test")


def merge(spark, table, *rows):
    silver.merge_into_silver(spark, spark.createDataFrame(list(rows), COLS), table, key="claim_id")
    return {r["claim_id"]: r["status"] for r in spark.table(table).collect()}


def test_same_input_twice_changes_nothing(spark, table):
    rows = [("CL1", "Open", "2026-01-01 10:00:00"), ("CL2", "Paid", "2026-01-01 10:00:00")]
    assert merge(spark, table, *rows) == merge(spark, table, *rows) == {"CL1": "Open", "CL2": "Paid"}
    assert spark.table(table).count() == 2


def test_updates_existing_and_inserts_new(spark, table):
    merge(spark, table, ("CL1", "Open", "2026-01-01 10:00:00"))
    after = merge(spark, table, ("CL1", "Paid", "2026-01-05 10:00:00"), ("CL2", "Open", "2026-01-05 10:00:00"))
    assert after == {"CL1": "Paid", "CL2": "Open"}


def test_late_file_does_not_undo_a_newer_status(spark, table):
    merge(spark, table, ("CL1", "Paid", "2026-01-05 10:00:00"))
    assert merge(spark, table, ("CL1", "Open", "2026-01-01 10:00:00")) == {"CL1": "Paid"}


def test_duplicates_in_one_file_do_not_break_the_merge(spark, table):
    merge(spark, table, ("CL1", "Open", "2026-01-01 10:00:00"))
    after = merge(spark, table, ("CL1", "Approved", "2026-01-03 10:00:00"), ("CL1", "Paid", "2026-01-05 10:00:00"))
    assert after == {"CL1": "Paid"}
