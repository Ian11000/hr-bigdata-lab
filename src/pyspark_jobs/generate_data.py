"""Generate a synthetic HR employee dataset for the lab exercises.

Row generation is fully vectorized with NumPy/pandas so it scales to millions of rows;
only employee names are drawn from a bounded Faker-generated pool and resampled, since
calling Faker once per row is the actual bottleneck at that scale.
"""
import argparse
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

DEPARTMENTS = ["Engineering", "Sales", "Marketing", "HR", "Finance", "Support", "Operations"]
JOB_LEVELS = ["Junior", "Mid", "Senior", "Lead", "Manager", "Director"]
JOB_LEVEL_WEIGHTS = [30, 30, 20, 10, 7, 3]
DEPARTMENT_BASE_SALARY = {
    "Engineering": 95000,
    "Sales": 70000,
    "Marketing": 65000,
    "HR": 60000,
    "Finance": 80000,
    "Support": 50000,
    "Operations": 62000,
}
LEVEL_MULTIPLIER = {
    "Junior": 0.7,
    "Mid": 1.0,
    "Senior": 1.3,
    "Lead": 1.6,
    "Manager": 1.9,
    "Director": 2.5,
}


def generate_employees(n_rows: int, seed: int = 42, name_pool_size: int = 20_000) -> pd.DataFrame:
    rng = np.random.default_rng(seed)

    department = rng.choice(DEPARTMENTS, size=n_rows)
    level_weights = np.array(JOB_LEVEL_WEIGHTS, dtype=float)
    level_weights /= level_weights.sum()
    job_level = rng.choice(JOB_LEVELS, size=n_rows, p=level_weights)

    tenure_years = np.minimum(rng.exponential(scale=3.5, size=n_rows), 30.0).round(1)

    base_salary = pd.Series(department).map(DEPARTMENT_BASE_SALARY).to_numpy()
    level_mult = pd.Series(job_level).map(LEVEL_MULTIPLIER).to_numpy()
    salary = np.round(base_salary * level_mult * rng.normal(loc=1.0, scale=0.08, size=n_rows), 2)

    performance_rating = np.clip(rng.normal(loc=3.2, scale=0.9, size=n_rows), 1, 5).astype(int)

    attrition_prob = np.clip(0.35 - 0.02 * tenure_years - 0.03 * performance_rating, 0.03, 0.6)
    attrited = rng.random(n_rows) < attrition_prob

    age = np.clip(rng.normal(loc=35, scale=8, size=n_rows), 21, 65).astype(int)

    today = pd.Timestamp.today().normalize()
    days_range = 15 * 365
    hire_offsets = rng.integers(0, days_range, size=n_rows)
    hire_dates = (today - pd.to_timedelta(hire_offsets, unit="D")).strftime("%Y-%m-%d")

    fake = Faker()
    Faker.seed(seed)
    pool_size = min(n_rows, name_pool_size)
    name_pool = np.array([fake.name() for _ in range(pool_size)])
    names = name_pool[rng.integers(0, pool_size, size=n_rows)]

    return pd.DataFrame(
        {
            "employee_id": np.arange(1, n_rows + 1),
            "name": names,
            "department": department,
            "job_level": job_level,
            "age": age,
            "tenure_years": tenure_years,
            "salary": salary,
            "performance_rating": performance_rating,
            "attrited": attrited,
            "hire_date": hire_dates,
        }
    )


def write_csv(df: pd.DataFrame, out_path: Path) -> None:
    out_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(out_path, index=False)


def write_partitioned_parquet(df: pd.DataFrame, out_path: Path, partition_by: list[str]) -> None:
    from pyspark_jobs.spark_session import get_spark

    spark = get_spark("hr-bigdata-lab-generate")
    try:
        spark.conf.set("spark.sql.execution.arrow.pyspark.enabled", "true")
        sdf = spark.createDataFrame(df)
        writer = sdf.write.mode("overwrite")
        if partition_by:
            writer = writer.partitionBy(*partition_by)
        writer.parquet(str(out_path))
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    repo_root = Path(__file__).resolve().parents[2]
    parser.add_argument("--rows", type=int, default=50_000, help="Number of employee records to generate")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument("--format", choices=["csv", "parquet"], default="csv")
    parser.add_argument(
        "--partition-by",
        default="department",
        help="Comma-separated columns to partition by (parquet only, empty string for none)",
    )
    parser.add_argument("--out", type=Path, default=None, help="Output path (file for csv, directory for parquet)")
    args = parser.parse_args()

    default_out = repo_root / "data" / ("employees.csv" if args.format == "csv" else "employees_parquet")
    out_path = args.out or default_out

    df = generate_employees(args.rows, seed=args.seed)

    if args.format == "csv":
        write_csv(df, out_path)
    else:
        partition_by = [c for c in args.partition_by.split(",") if c]
        write_partitioned_parquet(df, out_path, partition_by)

    print(f"Wrote {len(df):,} rows to {out_path} ({args.format})")


if __name__ == "__main__":
    main()
