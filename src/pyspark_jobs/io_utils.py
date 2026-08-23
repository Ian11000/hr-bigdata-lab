"""Shared read helpers so jobs can transparently work with CSV or partitioned Parquet input."""
from pyspark.sql import DataFrame, SparkSession


def load_employees(spark: SparkSession, path: str, fmt: str = "csv") -> DataFrame:
    if fmt == "parquet":
        return spark.read.parquet(path)
    return spark.read.option("header", True).option("inferSchema", True).csv(path)
