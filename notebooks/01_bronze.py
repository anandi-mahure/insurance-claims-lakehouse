# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze
# MAGIC
# MAGIC **Goal:** land every raw file in a bronze Delta table exactly as received,
# MAGIC plus `_ingested_at` and `_source_file`.
# MAGIC
# MAGIC The logic lives in `src/lakehouse/bronze.py`, where the tests can check it.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from pyspark.sql import functions as F  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/raw"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Load every source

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
# MAGIC ## Checks
# MAGIC 1. Row counts match `_manifest_full.json`.
# MAGIC 2. Run the load again. Counts must not change.
# MAGIC 3. `DESCRIBE HISTORY` shows two versions.

# COMMAND ----------

display(spark.sql(f"DESCRIBE HISTORY {CATALOG}.{SCHEMA}.bronze_claims"))

# COMMAND ----------

display(spark.table(f"{CATALOG}.{SCHEMA}.bronze_claims").groupBy("_source_file").count())
