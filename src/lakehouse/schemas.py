"""Explicit schemas for the raw (bronze) files.

Week 1 exercise: CUSTOMERS_SCHEMA is done as a worked example.
Write the other three yourself by reading the generator and one raw file.

Rule for bronze: read dates and timestamps as STRINGS. Bronze keeps data
exactly as received, so a bad value like "31/02/2026" must survive into
bronze. Silver is where you parse and clean.
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

# Worked example
CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("date_of_birth", StringType()),
    StructField("email", StringType()),
    StructField("region", StringType()),
    StructField("created_at", StringType()),
])

# TODO (week 1): policies_full.csv
# Columns: policy_id, customer_id, product, start_date, end_date,
#          annual_premium, status, updated_at
# Hint: annual_premium is a number with decimals. Which type fits?
POLICIES_SCHEMA = StructType([
    StructField("policy_id", StringType(), nullable=False),
    StructField("customer_id", StringType()),
    StructField("product", StringType()),
    StructField("start_date", StringType()),
    StructField("end_date", StringType()),
    StructField("annual_premium", DoubleType()),
    StructField("status", StringType()),
    StructField("updated_at", StringType()),
])

# TODO (week 1): claims_full.json (JSON lines)
# Columns: claim_id, policy_id, claim_date, reported_date, claim_type,
#          claim_amount, status, updated_at
# Hint: claim_amount can be null or negative in the raw data. Should the
#       schema reject those, or let them through to bronze?
CLAIMS_SCHEMA = StructType([
    StructField("claim_id", StringType(), nullable=False),
    StructField("policy_id", StringType()),
    StructField("claim_date", StringType()),
    StructField("reported_date", StringType()),
    StructField("claim_type", StringType()),
    # nullable: bronze keeps null and negative amounts; silver flags them
    StructField("claim_amount", DoubleType()),
    StructField("status", StringType()),
    StructField("updated_at", StringType()),
])

# TODO (week 1): payments_full.csv
# Columns: payment_id, claim_id, payment_date, amount, method
PAYMENTS_SCHEMA = StructType([
    StructField("payment_id", StringType(), nullable=False),
    StructField("claim_id", StringType()),
    StructField("payment_date", StringType()),
    StructField("amount", DoubleType()),
    StructField("method", StringType()),
])

