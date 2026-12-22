# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Quality gate
# MAGIC
# MAGIC **Goal:** split silver claims into trusted and quarantined, with the
# MAGIC reasons attached. If too many fail, this notebook fails, and the job stops
# MAGIC before the gold layer is built.
# MAGIC
# MAGIC The rules live in `src/lakehouse/quality_gate.py`, where the tests can check them.

# COMMAND ----------

import os
import sys

sys.path.append(os.path.abspath("../src"))

from datetime import date  # noqa: E402

from pyspark.sql import functions as F  # noqa: E402

from lakehouse import quality_gate  # noqa: E402

CATALOG, SCHEMA = "workspace", "insurance"
T = lambda name: f"{CATALOG}.{SCHEMA}.{name}"  # noqa: E731
AS_OF = date(2026, 12, 14)  # the day of the newest file: later claim dates are in the future

# COMMAND ----------

claims = spark.table(T("silver_claims"))
trusted, quarantined = quality_gate.apply_gate(claims, AS_OF)

total, held = claims.count(), quarantined.count()
quality_gate.enforce(total, held)
print({"silver": total, "trusted": trusted.count(), "quarantined": held, **quality_gate.summarise(quarantined)})

# COMMAND ----------

tables = {
    "silver_claims_trusted": trusted,
    "silver_claims_quarantined": quarantined.withColumn("failed_rules", F.array_join("failed_rules", ", ")),
}
for name, df in tables.items():
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").saveAsTable(T(name))
    print(name, spark.table(T(name)).count())
