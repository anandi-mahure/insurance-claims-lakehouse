"""Quality gate: decide which claims are safe to report on.

Silver flags problems. The gate acts on them: every claim goes to either the
trusted set or quarantine, with the reasons attached. If too many claims
fail, the run stops, because that usually means the source is broken.
"""

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


class QualityGateError(Exception):
    """Too many claims failed the gate."""


def rules(as_of: date) -> dict:
    """Reason -> condition that is true when a claim fails."""
    return {
        "missing_amount": F.col("claim_amount").isNull(),
        "negative_amount": F.col("claim_amount") < 0,
        "invalid_claim_date": F.col("claim_date_invalid"),
        "future_claim_date": F.col("claim_date") > F.lit(as_of),
        "unknown_policy": F.col("is_orphan"),
        "missing_status": F.col("status").isNull(),
    }


def apply_gate(claims: DataFrame, as_of: date) -> tuple[DataFrame, DataFrame]:
    """Split claims into (trusted, quarantined). No claim is dropped."""
    # coalesce: a null condition (for example null < 0) means "did not fail"
    failed = [F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for name, cond in rules(as_of).items()]
    checked = claims.withColumn("failed_rules", F.array_compact(F.array(*failed)))
    trusted = checked.filter(F.size("failed_rules") == 0).drop("failed_rules")
    quarantined = checked.filter(F.size("failed_rules") > 0)
    return trusted, quarantined


def summarise(quarantined: DataFrame) -> dict[str, int]:
    """Claims per reason. A claim with two problems is counted under both."""
    rows = quarantined.select(F.explode("failed_rules").alias("rule")).groupBy("rule").count().collect()
    return {r["rule"]: r["count"] for r in sorted(rows, key=lambda r: r["rule"])}


def enforce(total: int, quarantined: int, max_share: float = 0.10) -> None:
    """Stop the run if more than `max_share` of claims failed."""
    if total == 0:
        raise QualityGateError("no claims arrived")
    share = quarantined / total
    if share > max_share:
        raise QualityGateError(f"{share:.1%} of claims failed the gate, limit is {max_share:.0%}")
