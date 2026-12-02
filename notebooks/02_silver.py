# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver (week 2)
# MAGIC
# MAGIC **Goal:** typed, cleaned, deduplicated claims with orphans flagged,
# MAGIC loaded with MERGE so re-runs and incremental files never duplicate rows.
# MAGIC
# MAGIC Write the logic in `src/lakehouse/silver.py` and get
# MAGIC `pytest tests/test_silver.py` green first. Then run it here on real volumes.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

from lakehouse import silver  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A · Practice (Mon–Wed)
# MAGIC
# MAGIC Do each in PySpark AND in SQL. Interviews ask for both.
# MAGIC
# MAGIC 1. Orphan claims with a left anti join. How many? Compare with the manifest.
# MAGIC 2. The latest version of each claim with `row_number`.
# MAGIC 3. Month-on-month claim totals with `lag` (use claims with valid dates only).
# MAGIC 4. Top 3 claims by amount per claim_type (`dense_rank`). Why dense_rank here?
# MAGIC 5. Customers with more than 2 claims (join claims → policies → customers).

# COMMAND ----------

bronze_claims = spark.table(T("bronze_claims"))
bronze_policies = spark.table(T("bronze_policies"))

# TODO Part A


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B · Build silver claims (Thu)

# COMMAND ----------

policies = bronze_policies.select("policy_id").distinct()
silver_claims = silver.build_silver_claims(bronze_claims.drop("_ingested_at", "_source_file"), policies)

display(silver_claims.groupBy("is_orphan", "claim_date_invalid").count())

# COMMAND ----------

silver.merge_into_silver(spark, silver_claims, T("silver_claims"), key="claim_id")
print(spark.table(T("silver_claims")).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C · Prove MERGE is idempotent and handles increments (Fri)
# MAGIC
# MAGIC 1. Run the MERGE cell again. The count must not change.
# MAGIC 2. Generate the incremental day (last cell of notebook 00).
# MAGIC 3. Re-read bronze including the new file (re-run notebook 01 with
# MAGIC    `*_full.*` changed to `*`), rebuild silver, MERGE again.
# MAGIC 4. Check: new claims added, updated claims show their new status, no duplicates.

# COMMAND ----------

dupes = (spark.table(T("silver_claims"))
         .groupBy("claim_id").count().filter("count > 1").count())
print("duplicate claim_ids in silver:", dupes)  # must be 0
