# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC
# MAGIC **Goal:** typed, cleaned, deduplicated claims with orphans flagged,
# MAGIC loaded with MERGE so re-runs and daily files never duplicate rows.
# MAGIC
# MAGIC The logic lives in `src/lakehouse/silver.py`, where the tests can check it.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

from lakehouse import bronze, schemas, silver  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731


def save(df, name):
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T(name))


# COMMAND ----------

# MAGIC %md
# MAGIC ## Customers, policies and payments
# MAGIC Policies keep every version, including the ones in the daily file. The
# MAGIC gold layer needs them for history.

# COMMAND ----------

LOAD_COLUMNS = ("_ingested_at", "_source_file")

daily_policies = bronze.read_raw(spark, f"{RAW}/policies/policies_2*.csv", "csv", schemas.POLICIES_SCHEMA)
all_policies = spark.table(T("bronze_policies")).drop(*LOAD_COLUMNS).unionByName(daily_policies)

save(silver.build_silver_customers(spark.table(T("bronze_customers"))), "silver_customers")
save(silver.build_silver_policies(all_policies), "silver_policies")
save(
    spark.table(T("bronze_payments")).select(
        "payment_id", "claim_id",
        F.to_date("payment_date").alias("payment_date"),
        F.col("amount").cast("decimal(12,2)").alias("amount"),
        "method",
    ),
    "silver_payments",
)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Claims: the full load, then the daily file, both with MERGE

# COMMAND ----------

policies = spark.table(T("silver_policies")).select("policy_id").distinct()
full = silver.build_silver_claims(spark.table(T("bronze_claims")).drop(*LOAD_COLUMNS), policies)
daily = silver.build_silver_claims(
    bronze.read_raw(spark, f"{RAW}/claims/claims_2*.json", "json", schemas.CLAIMS_SCHEMA), policies)

silver.merge_into_silver(spark, full, T("silver_claims"), key="claim_id")
after_full = spark.table(T("silver_claims")).count()
silver.merge_into_silver(spark, daily, T("silver_claims"), key="claim_id")
after_daily = spark.table(T("silver_claims")).count()
print("after the full load:", after_full, "| after the daily file:", after_daily)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that MERGE is idempotent
# MAGIC Merging the same daily file again must change nothing, and no claim may appear twice.

# COMMAND ----------

silver.merge_into_silver(spark, daily, T("silver_claims"), key="claim_id")
claims = spark.table(T("silver_claims"))
assert claims.count() == after_daily, "a second MERGE changed the row count"
assert claims.select("claim_id").distinct().count() == after_daily, "a claim appears twice"
print("second MERGE changed nothing:", after_daily, "claims, no duplicates")

# COMMAND ----------

display(claims.groupBy("is_orphan", "claim_date_invalid").count())
display(spark.sql(f"DESCRIBE HISTORY {T('silver_claims')}"))
