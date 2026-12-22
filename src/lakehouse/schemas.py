"""Explicit schemas for the raw (bronze) files.

Rule for bronze: read dates and timestamps as STRINGS. Bronze keeps data
exactly as received, so a bad value like "31/02/2026" must survive into
bronze. Silver parses and cleans.
"""

from pyspark.sql.types import DoubleType, StringType, StructField, StructType

CUSTOMERS_SCHEMA = StructType([
    StructField("customer_id", StringType(), nullable=False),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("date_of_birth", StringType()),
    StructField("email", StringType()),
    StructField("region", StringType()),
    StructField("created_at", StringType()),
])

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

PAYMENTS_SCHEMA = StructType([
    StructField("payment_id", StringType(), nullable=False),
    StructField("claim_id", StringType()),
    StructField("payment_date", StringType()),
    StructField("amount", DoubleType()),
    StructField("method", StringType()),
])

