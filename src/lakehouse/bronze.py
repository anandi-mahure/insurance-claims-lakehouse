"""Bronze layer: land raw files as-is, plus load metadata.

Week 1. Fill in each TODO. Run `pytest tests/test_bronze.py` to check.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def read_raw(spark: SparkSession, path: str, fmt: str, schema: StructType) -> DataFrame:
    """Read raw files with an explicit schema.

    fmt is "csv" or "json". CSV files have a header row.

    TODO (week 1)
    Hints:
      - spark.read.format(fmt).schema(schema)
      - CSV needs .option("header", True)
      - JSON lines needs no special option
      - Do NOT use inferSchema. Why not? (Week 1, interview question 2)
    """
    reader = spark.read.format(fmt).schema(schema)
    if fmt == "csv":
        reader = reader.option("header", True)
    return reader.load(path)


def add_load_metadata(df: DataFrame) -> DataFrame:
    """Add two columns every bronze table needs.

    _ingested_at : when this load ran (a timestamp)
    _source_file : the full path of the file each row came from

    TODO (week 1)
    Hints:
      - F.current_timestamp()
      - Spark exposes a hidden column `_metadata` on file reads.
        Its field `file_path` holds the source path: F.col("_metadata.file_path")
      - This only works on a DataFrame read straight from files.
    """
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def write_bronze(df: DataFrame, table_name: str) -> None:
    """Write a DataFrame to a bronze Delta table (Databricks only).

    Week 1: overwrite is fine. Re-running must not double the rows.
    Week 2: you'll switch silver to MERGE; bronze stays append/overwrite.

    TODO (week 1)
    Hints:
      - df.write.format("delta").mode(...).saveAsTable(table_name)
      - Which mode stops a re-run from duplicating rows?
      - table_name looks like "workspace.insurance.bronze_claims"
    """
    raise NotImplementedError("week 1: write_bronze")


# Keeps imports used until you implement the functions.
_ = (F, StructType)
