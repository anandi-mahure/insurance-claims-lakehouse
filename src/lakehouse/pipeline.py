"""Run bronze, silver and the quality gate outside Databricks.

Reads the raw files, applies the same transforms as the notebooks and writes
Parquet for dbt to build the gold layer from.

    python -m lakehouse.pipeline --raw data/raw --out data/silver --as-of 2026-12-07
"""

import argparse
import json
from datetime import date
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from lakehouse import bronze, quality_gate, schemas, silver


def run(spark: SparkSession, raw: Path, out: Path, as_of: date, max_share: float = 0.10) -> dict:
    def load(name, fmt, schema):
        return bronze.read_raw(spark, str(raw / name / f"*.{fmt}"), fmt, schema)

    customers = silver.build_silver_customers(load("customers", "csv", schemas.CUSTOMERS_SCHEMA))
    policies = silver.build_silver_policies(load("policies", "csv", schemas.POLICIES_SCHEMA))
    raw_claims = load("claims", "json", schemas.CLAIMS_SCHEMA)
    claims = silver.build_silver_claims(raw_claims, policies.select("policy_id").distinct()).cache()
    payments = load("payments", "csv", schemas.PAYMENTS_SCHEMA).select(
        "payment_id", "claim_id",
        F.to_date("payment_date").alias("payment_date"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        "method",
    )

    trusted, quarantined = quality_gate.apply_gate(claims, as_of)
    report = {
        "as_of": as_of.isoformat(),
        "raw_claims": raw_claims.count(),
        "silver_claims": claims.count(),
        "trusted_claims": trusted.count(),
        "quarantined_claims": quarantined.count(),
        "quarantine_reasons": quality_gate.summarise(quarantined),
    }
    quality_gate.enforce(report["silver_claims"], report["quarantined_claims"], max_share)

    tables = {
        "customers": customers,
        "policies": policies,
        "claims_trusted": trusted,
        "claims_quarantined": quarantined.withColumn("failed_rules", F.array_join("failed_rules", ", ")),
        "payments": payments,
    }
    for name, df in tables.items():
        df.coalesce(1).write.mode("overwrite").parquet(str(out / name))
    (out / "run_report.json").write_text(json.dumps(report, indent=2))
    return report


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--raw", type=Path, default=Path("data/raw"))
    ap.add_argument("--out", type=Path, default=Path("data/silver"))
    ap.add_argument("--as-of", type=date.fromisoformat, required=True, help="claims after this date are in the future")
    ap.add_argument("--max-share", type=float, default=0.10, help="stop if more than this share of claims fail")
    args = ap.parse_args()

    spark = (
        SparkSession.builder.master("local[*]").appName("claims-lakehouse")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    try:
        print(json.dumps(run(spark, args.raw, args.out, args.as_of, args.max_share), indent=2))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
