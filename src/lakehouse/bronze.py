"""Bronze layer: land raw files as-is, plus load metadata.
"""

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StructType


def read_raw(spark: SparkSession, path: str, fmt: str, schema: StructType) -> DataFrame:
    """Read raw files with an explicit schema.

    fmt is "csv" or "json". CSV files have a header row. The schema is never
    inferred, so a bad value cannot change a column type between loads.
    """
    reader = spark.read.format(fmt).schema(schema)
    if fmt == "csv":
        reader = reader.option("header", True)
    return reader.load(path)


def add_load_metadata(df: DataFrame) -> DataFrame:
    """Add two columns every bronze table needs.

    _ingested_at : when this load ran (a timestamp)
    _source_file : the full path of the file each row came from
    """
    return (
        df.withColumn("_ingested_at", F.current_timestamp())
        .withColumn("_source_file", F.col("_metadata.file_path"))
    )


def write_bronze(df: DataFrame, table_name: str) -> None:
    """Write a DataFrame to a bronze Delta table (Databricks only).

    Overwrite, not append, so a re-run does not double the rows.
    """
    df.write.format("delta").mode("overwrite").saveAsTable(table_name)
