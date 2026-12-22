"""Silver layer: clean, type, deduplicate, flag problems.

Each function takes a DataFrame and returns a DataFrame, so it can be
tested with tiny hand-made data.
"""

from pyspark.sql import DataFrame
from pyspark.sql import Window
from pyspark.sql import functions as F

VALID_CLAIM_STATUSES = ["Open", "Approved", "Rejected", "Paid"]


def clean_claim_status(df: DataFrame) -> DataFrame:
    """Normalise `status`: trim spaces, fix case, blank becomes null.

    "  paid " -> "Paid", "approved" -> "Approved", "" -> null
    """
    cleaned = F.initcap(F.trim(F.col("status")))
    return df.withColumn(
        "status", F.when(cleaned == "", None).otherwise(cleaned)
    )


def parse_claim_dates(df: DataFrame) -> DataFrame:
    """Parse claim_date and reported_date from strings to dates.

    Valid format is yyyy-MM-dd. Anything else ("31/02/2026", "not a date")
    becomes null, and a boolean column `claim_date_invalid` is True for those rows.
    """
    # try_to_timestamp returns null on a bad value instead of raising
    # under ANSI mode (Databricks serverless); to_date would raise there.
    def parse(col):
        return F.try_to_timestamp(F.col(col), F.lit("yyyy-MM-dd")).cast("date")

    return (
        df.withColumn("claim_date_parsed", parse("claim_date"))
        .withColumn(
            "claim_date_invalid",
            F.col("claim_date").isNotNull() & F.col("claim_date_parsed").isNull(),
        )
        .withColumn("claim_date", F.col("claim_date_parsed"))
        .withColumn("reported_date", parse("reported_date"))
        .drop("claim_date_parsed")
    )


def cast_claim_amount(df: DataFrame) -> DataFrame:
    """Cast claim_amount to decimal(12,2).

    Money should not be a float: floats can't represent 0.10 exactly.
    """
    return df.withColumn("claim_amount", F.col("claim_amount").cast("decimal(12,2)"))


def dedupe_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep only the most recent row per key.

    If claim CL1 appears twice, keep the row with the latest `order_col`.
    """
    # row_number, not rank: on a tie rank gives both rows 1 and the
    # duplicate survives; row_number always picks exactly one.
    window = Window.partitionBy(key).orderBy(F.col(order_col).desc())
    return (
        df.withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )


def find_orphan_claims(claims: DataFrame, policies: DataFrame) -> DataFrame:
    """Return claims whose policy_id does not exist in policies."""
    policy_ids = policies.select("policy_id").distinct()
    return claims.join(policy_ids, on="policy_id", how="left_anti").select(claims.columns)


def flag_orphans(claims: DataFrame, policies: DataFrame) -> DataFrame:
    """Add a boolean column `is_orphan` to every claim (don't drop any)."""
    # distinct first: a policy with two versions would otherwise
    # match each claim twice and duplicate it
    policy_ids = policies.select(
        F.col("policy_id"), F.lit(True).alias("_has_policy")
    ).distinct()
    return (
        claims.join(policy_ids, on="policy_id", how="left")
        .withColumn("is_orphan", F.col("_has_policy").isNull())
        .drop("_has_policy")
        .select(*claims.columns, "is_orphan")
    )


def build_silver_claims(raw_claims: DataFrame, policies: DataFrame) -> DataFrame:
    """Chain the steps above into the silver claims table.

    Order matters:
    clean status -> parse dates -> cast amount -> dedupe -> flag orphans
    """
    # Dedupe after cleaning so status variants don't matter, and before
    # the join so each claim is flagged once.
    return (
        raw_claims.transform(clean_claim_status)
        .transform(parse_claim_dates)
        .transform(cast_claim_amount)
        .transform(lambda df: dedupe_latest(df, key="claim_id", order_col="updated_at"))
        .transform(lambda df: flag_orphans(df, policies))
    )


def build_silver_policies(raw_policies: DataFrame) -> DataFrame:
    """Type the policy columns and keep every version of each policy.

    Policies change over time, so all versions stay: the gold layer needs
    them to match a claim to the policy as it was on the claim date.
    """
    return raw_policies.select(
        "policy_id",
        "customer_id",
        "product",
        F.to_date("start_date").alias("start_date"),
        F.to_date("end_date").alias("end_date"),
        F.col("annual_premium").cast("decimal(12,2)").alias("annual_premium"),
        "status",
        F.to_timestamp("updated_at").alias("updated_at"),
    ).dropDuplicates(["policy_id", "updated_at"])


def build_silver_customers(raw_customers: DataFrame) -> DataFrame:
    """One row per customer. A blank email becomes null."""
    email = F.trim(F.col("email"))
    return dedupe_latest(
        raw_customers.withColumn("email", F.when(email != "", email)),
        key="customer_id",
        order_col="created_at",
    ).select("customer_id", "first_name", "last_name", "email", "region")


def merge_into_silver(spark, updates: DataFrame, table_name: str, key: str,
                      order_col: str = "updated_at") -> None:
    """Upsert `updates` into a silver Delta table.

    Running it twice with the same input gives the same table. Updates are
    deduplicated first, because MERGE fails if two source rows match one
    target row. An older version never overwrites a newer one, so a file that
    arrives late cannot undo a later change.
    """
    from delta.tables import DeltaTable

    updates = dedupe_latest(updates, key=key, order_col=order_col)
    if not spark.catalog.tableExists(table_name):
        updates.write.format("delta").saveAsTable(table_name)
        return
    (
        DeltaTable.forName(spark, table_name).alias("t")
        .merge(updates.alias("s"), f"t.{key} = s.{key}")
        .whenMatchedUpdateAll(condition=f"s.{order_col} >= t.{order_col}")
        .whenNotMatchedInsertAll()
        .execute()
    )
