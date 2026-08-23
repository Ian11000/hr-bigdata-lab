"""Shared SparkSession factory for the lab's PySpark jobs."""
from pyspark.sql import SparkSession


def get_spark(app_name: str = "hr-bigdata-lab", master: str = "local[*]") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .master(master)
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )
