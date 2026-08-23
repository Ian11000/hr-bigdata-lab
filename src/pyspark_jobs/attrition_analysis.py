"""Load the HR employee dataset, clean it, and compute attrition analytics with PySpark."""
import argparse
from pathlib import Path

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pyspark_jobs.io_utils import load_employees
from pyspark_jobs.spark_session import get_spark


def clean_employees(df: DataFrame) -> DataFrame:
    df = df.dropna(subset=["employee_id", "department", "salary"])
    df = df.dropDuplicates(["employee_id"])
    df = df.filter((F.col("salary") > 0) & (F.col("tenure_years") >= 0))
    df = df.withColumn("attrited", F.col("attrited").cast("boolean"))
    return df


def add_tenure_bucket(df: DataFrame) -> DataFrame:
    return df.withColumn(
        "tenure_bucket",
        F.when(F.col("tenure_years") < 1, "<1yr")
        .when(F.col("tenure_years") < 3, "1-3yr")
        .when(F.col("tenure_years") < 5, "3-5yr")
        .when(F.col("tenure_years") < 10, "5-10yr")
        .otherwise("10yr+"),
    )


def attrition_by_department(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("department")
        .agg(
            F.count("*").alias("headcount"),
            F.sum(F.col("attrited").cast("int")).alias("attrited_count"),
            F.round(F.avg("salary"), 2).alias("avg_salary"),
        )
        .withColumn("attrition_rate", F.round(F.col("attrited_count") / F.col("headcount"), 4))
        .orderBy(F.desc("attrition_rate"))
    )


def attrition_by_tenure_bucket(df: DataFrame) -> DataFrame:
    return (
        add_tenure_bucket(df)
        .groupBy("tenure_bucket")
        .agg(
            F.count("*").alias("headcount"),
            F.sum(F.col("attrited").cast("int")).alias("attrited_count"),
        )
        .withColumn("attrition_rate", F.round(F.col("attrited_count") / F.col("headcount"), 4))
        .orderBy("tenure_bucket")
    )


def salary_by_level_and_department(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("department", "job_level")
        .agg(
            F.count("*").alias("headcount"),
            F.round(F.avg("salary"), 2).alias("avg_salary"),
            F.round(F.avg("performance_rating"), 2).alias("avg_performance_rating"),
        )
        .orderBy("department", "job_level")
    )


def run(input_path: str, output_dir: str, fmt: str = "csv") -> None:
    spark = get_spark("hr-attrition-analysis")
    try:
        raw = load_employees(spark, input_path, fmt=fmt)
        clean = clean_employees(raw).cache()

        results = {
            "attrition_by_department": attrition_by_department(clean),
            "attrition_by_tenure_bucket": attrition_by_tenure_bucket(clean),
            "salary_by_level_and_department": salary_by_level_and_department(clean),
        }

        out_root = Path(output_dir)
        out_root.mkdir(parents=True, exist_ok=True)
        for name, result_df in results.items():
            result_df.show(20, truncate=False)
            (
                result_df.coalesce(1)
                .write.mode("overwrite")
                .option("header", True)
                .csv(str(out_root / name))
            )
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    repo_root = Path(__file__).resolve().parents[2]
    parser.add_argument("--format", choices=["csv", "parquet"], default="csv")
    parser.add_argument("--input", default=None)
    parser.add_argument("--output", default=str(repo_root / "data" / "output"))
    args = parser.parse_args()

    default_input = repo_root / "data" / ("employees.csv" if args.format == "csv" else "employees_parquet")
    run(args.input or str(default_input), args.output, fmt=args.format)


if __name__ == "__main__":
    main()
