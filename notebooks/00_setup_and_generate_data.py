# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Set up and generate data
# MAGIC
# MAGIC Run this once. It creates a schema and a volume in Unity Catalog, then
# MAGIC writes synthetic insurance files into the volume.
# MAGIC
# MAGIC **All data is synthetic.** Say so in your README and in interviews.

# COMMAND ----------

# MAGIC %pip install faker

# COMMAND ----------

CATALOG = "workspace"      # Databricks Free Edition's default catalog
SCHEMA = "insurance"
VOLUME = "raw"
RAW = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print("Raw files will go to", RAW)

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../data_generator"))
import generate_data as gen  # noqa: E402

from pathlib import Path  # noqa: E402

result = gen.full_load(Path(RAW), n_customers=5000, seed=42)
result

# COMMAND ----------

# MAGIC %md
# MAGIC ## Check what landed
# MAGIC The manifest lists how many defects were injected. Keep it: in week 2
# MAGIC and week 6 your checks should find these same numbers.

# COMMAND ----------

display(dbutils.fs.ls(RAW))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Week 2 only: generate one incremental day
# MAGIC Run this cell in week 2, after silver works on the full load.

# COMMAND ----------

from datetime import date  # noqa: E402

gen.incremental(Path(RAW), n_customers=5000, seed=42, day=date(2026, 12, 14))
