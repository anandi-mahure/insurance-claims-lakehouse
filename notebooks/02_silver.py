# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver
# MAGIC
# MAGIC **Goal:** typed, cleaned, deduplicated claims with orphans flagged,
# MAGIC loaded with MERGE so re-runs and incremental files never duplicate rows.
# MAGIC
# MAGIC The logic lives in `src/lakehouse/silver.py`, where the tests can check it.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

from lakehouse import silver  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731

# COMMAND ----------

bronze_claims = spark.table(T("bronze_claims"))
bronze_policies = spark.table(T("bronze_policies"))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Build silver claims

# COMMAND ----------

policies = bronze_policies.select("policy_id").distinct()
silver_claims = silver.build_silver_claims(bronze_claims.drop("_ingested_at", "_source_file"), policies)

display(silver_claims.groupBy("is_orphan", "claim_date_invalid").count())

# COMMAND ----------

silver.merge_into_silver(spark, silver_claims, T("silver_claims"), key="claim_id")
print(spark.table(T("silver_claims")).count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check that MERGE is idempotent
# MAGIC Run the MERGE cell again. The count must not change, and no claim may appear twice.

# COMMAND ----------

dupes = (spark.table(T("silver_claims"))
         .groupBy("claim_id").count().filter("count > 1").count())
print("duplicate claim_ids in silver:", dupes)  # must be 0
