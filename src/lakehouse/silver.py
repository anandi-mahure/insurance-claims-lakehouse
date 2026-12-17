"""Silver layer: clean, type, deduplicate, flag problems.

Week 2. Fill in each TODO. Run `pytest tests/test_silver.py` to check.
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

    TODO (week 2)
    Hints:
      - F.trim, F.initcap
      - F.when(condition, value).otherwise(other)
      - An empty string after trimming should become null, not ""
    """
    cleaned = F.initcap(F.trim(F.col("status")))
    return df.withColumn(
        "status", F.when(cleaned == "", None).otherwise(cleaned)
    )


def parse_claim_dates(df: DataFrame) -> DataFrame:
    """Parse claim_date and reported_date from strings to dates.

    Valid format is yyyy-MM-dd. Anything else ("31/02/2026", "not a date")
    becomes null, and a boolean column `claim_date_invalid` is True for those rows.

    TODO (week 2)
    Hints:
      - F.to_date(col, "yyyy-MM-dd") works locally, but Databricks serverless
        runs in ANSI mode, where a bad date raises an error instead of null.
        Look for a "try_" function that returns null on failure instead.
        (It must exist in PySpark 3.5 so the local tests pass too.)
      - Invalid = the original string was not null, but the parsed date is null
      - Parse reported_date the same way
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

    TODO (week 2)
    Hints:
      - F.col("claim_amount").cast("decimal(12,2)")
      - Don't drop nulls or negatives here. Silver keeps them; the
        quality gate in week 6 decides what happens to them.
    """
    return df.withColumn("claim_amount", F.col("claim_amount").cast("decimal(12,2)"))


def dedupe_latest(df: DataFrame, key: str, order_col: str) -> DataFrame:
    """Keep only the most recent row per key.

    If claim CL1 appears twice, keep the row with the latest `order_col`.

    TODO (week 2)
    Hints:
      - Window.partitionBy(key).orderBy(F.col(order_col).desc())
      - F.row_number().over(window)
      - Keep row number 1, then drop the helper column
      - Why row_number and not rank? (What happens on a tie?)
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
    """Return claims whose policy_id does not exist in policies.

    TODO (week 2)
    Hints:
      - One join type does exactly this. Which one returns rows from the
        left with NO match on the right?
      - The result should contain only the claims columns.
    """
    policy_ids = policies.select("policy_id").distinct()
    return claims.join(policy_ids, on="policy_id", how="left_anti").select(claims.columns)


def flag_orphans(claims: DataFrame, policies: DataFrame) -> DataFrame:
    """Add a boolean column `is_orphan` to every claim (don't drop any).

    TODO (week 2)
    Hints:
      - Left join claims to a distinct list of policy_ids
      - is_orphan = the joined policy column is null
      - Row count must stay the same as the input. Why could a join
        increase it, and how does `distinct` prevent that?
    """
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

    Order matters. Think about it before you write it:
    clean status -> parse dates -> cast amount -> dedupe -> flag orphans

    TODO (week 2)
    Hint: DataFrame.transform lets you chain functions neatly:
      df.transform(clean_claim_status).transform(parse_claim_dates) ...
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


def merge_into_silver(spark, updates: DataFrame, table_name: str, key: str) -> None:
    """Upsert `updates` into a silver Delta table (Databricks only).

    Matched on `key`: update all columns. Not matched: insert.
    Running it twice with the same input must give the same table.

    TODO (week 2)
    Hints:
      - from delta.tables import DeltaTable
      - DeltaTable.forName(spark, table_name).alias("t")
            .merge(updates.alias("s"), f"t.{key} = s.{key}")
            .whenMatchedUpdateAll()
            .whenNotMatchedInsertAll()
            .execute()
      - First run: the table doesn't exist yet. How will you create it?
        (spark.catalog.tableExists(table_name) helps.)
      - Dedupe `updates` BEFORE merging. MERGE fails if two source rows
        match the same target row. Try it without deduping and read the error.
    """
    raise NotImplementedError("week 2: merge_into_silver")

