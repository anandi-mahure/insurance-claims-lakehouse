# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze (week 1)
# MAGIC
# MAGIC **Goal:** land every raw file in a bronze Delta table exactly as received,
# MAGIC plus `_ingested_at` and `_source_file`.
# MAGIC
# MAGIC Part A is practice. Part B is the pipeline, using your functions in
# MAGIC `src/lakehouse/bronze.py`. Write the functions there, not here, so the
# MAGIC tests can check them.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part A · Practice (Mon–Thu)
# MAGIC
# MAGIC ### A1. inferSchema vs explicit schema
# MAGIC Read `customers` twice: once with `inferSchema=True`, once with
# MAGIC `schemas.CUSTOMERS_SCHEMA`. Print both schemas. What changed? Write your
# MAGIC answer as a comment.

# COMMAND ----------

# TODO A1


# COMMAND ----------

# MAGIC %md
# MAGIC ### A2. Twenty small statements on claims
# MAGIC Read `claims` (JSON) with `inferSchema` for now, then write one cell each:
# MAGIC
# MAGIC 1. Show 5 rows
# MAGIC 2. Count rows
# MAGIC 3. Select claim_id, status, claim_amount
# MAGIC 4. Filter claim_amount > 5000
# MAGIC 5. Filter claim_type == "Flood"
# MAGIC 6. Rename claim_amount to amount
# MAGIC 7. Add a column amount_in_aed (multiply by any fixed rate, as practice)
# MAGIC 8. Count distinct policy_id
# MAGIC 9. Count claims per status
# MAGIC 10. Sum claim_amount per claim_type
# MAGIC 11. Average claim_amount per claim_type, rounded to 2 dp
# MAGIC 12. Order by claim_amount descending, top 10
# MAGIC 13. Rows where claim_amount is null
# MAGIC 14. Rows where claim_amount < 0
# MAGIC 15. Rows where status has leading or trailing spaces
# MAGIC 16. Count claims per claim_id, keep only those with count > 1
# MAGIC 17. Add a column `is_large` = claim_amount > 10000
# MAGIC 18. Substring the year from claim_date
# MAGIC 19. Filter claims reported more than 14 days after claim_date (strings for now: think about why this is awkward)
# MAGIC 20. Do 9 again in Spark SQL with `createOrReplaceTempView`

# COMMAND ----------

# TODO A2


# COMMAND ----------

# MAGIC %md
# MAGIC ### A3. Nulls per column
# MAGIC One DataFrame showing the null count of every column in `claims`.
# MAGIC Hint: a list comprehension over `df.columns` inside `select`.

# COMMAND ----------

# TODO A3


# COMMAND ----------

# MAGIC %md
# MAGIC ### A4. Explain plans
# MAGIC Run `.explain()` on (a) a filter and (b) a `groupBy("status").count()`.
# MAGIC Find the word `Exchange` in one of them. What is it, and why only there?

# COMMAND ----------

# TODO A4


# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B · The bronze pipeline (Fri)

# COMMAND ----------

from lakehouse import bronze, schemas  # noqa: E402

SOURCES = {
    # table suffix: (folder, format, schema)
    "customers": ("customers", "csv", schemas.CUSTOMERS_SCHEMA),
    "policies": ("policies", "csv", schemas.POLICIES_SCHEMA),
    "claims": ("claims", "json", schemas.CLAIMS_SCHEMA),
    "payments": ("payments", "csv", schemas.PAYMENTS_SCHEMA),
}

for name, (folder, fmt, schema) in SOURCES.items():
    df = bronze.read_raw(spark, f"{RAW}/{folder}/*_full.*", fmt, schema)
    df = bronze.add_load_metadata(df)
    bronze.write_bronze(df, f"{CATALOG}.{SCHEMA}.bronze_{name}")
    print(name, df.count())

# COMMAND ----------

# MAGIC %md
# MAGIC ## Checks before you push
# MAGIC 1. Row counts match `_manifest_full.json`.
# MAGIC 2. Run Part B again. Counts must not change.
# MAGIC 3. `DESCRIBE HISTORY` shows two versions. What does each one record?

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {CATALOG}.{SCHEMA}.bronze_claims"))

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_claims").groupBy("_source_file").count())
