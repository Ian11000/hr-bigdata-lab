"""Compare Pandas vs PySpark wall-clock time for a groupby aggregation on the HR dataset."""
import argparse
import time
from pathlib import Path

import pandas as pd
from pyspark.sql import functions as F

from pyspark_jobs.io_utils import load_employees
from pyspark_jobs.spark_session import get_spark


def run_pandas(path: str, fmt: str) -> float:
    start = time.perf_counter()
    df = pd.read_parquet(path) if fmt == "parquet" else pd.read_csv(path)
    df.groupby("department").agg(
        headcount=("employee_id", "count"),
        avg_salary=("salary", "mean"),
        attrition_rate=("attrited", "mean"),
    )
    return time.perf_counter() - start


def run_pyspark(path: str, fmt: str) -> float:
    spark = get_spark("hr-bigdata-benchmark")
    try:
        start = time.perf_counter()
        df = load_employees(spark, path, fmt=fmt)
        (
            df.groupBy("department")
            .agg(
                F.count("employee_id").alias("headcount"),
                F.avg("salary").alias("avg_salary"),
                F.avg(F.col("attrited").cast("int")).alias("attrition_rate"),
            )
            .collect()
        )
        return time.perf_counter() - start
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    repo_root = Path(__file__).resolve().parents[2]
    parser.add_argument("--format", choices=["csv", "parquet"], default="csv")
    parser.add_argument("--input", default=None)
    args = parser.parse_args()

    default_input = repo_root / "data" / ("employees.csv" if args.format == "csv" else "employees_parquet")
    input_path = args.input or str(default_input)

    pandas_time = run_pandas(input_path, args.format)
    pyspark_time = run_pyspark(input_path, args.format)

    print(f"Pandas groupby:  {pandas_time:.4f}s")
    print(f"PySpark groupby: {pyspark_time:.4f}s")


if __name__ == "__main__":
    main()
