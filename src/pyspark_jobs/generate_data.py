"""Generate a synthetic HR employee dataset for the lab exercises."""
import argparse
import random
from pathlib import Path

import numpy as np
import pandas as pd
from faker import Faker

DEPARTMENTS = ["Engineering", "Sales", "Marketing", "HR", "Finance", "Support", "Operations"]
JOB_LEVELS = ["Junior", "Mid", "Senior", "Lead", "Manager", "Director"]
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


def generate_employees(n_rows: int, seed: int = 42) -> pd.DataFrame:
    random.seed(seed)
    np.random.seed(seed)
    fake = Faker()
    Faker.seed(seed)

    rows = []
    for employee_id in range(1, n_rows + 1):
        department = random.choice(DEPARTMENTS)
        level = random.choices(JOB_LEVELS, weights=[30, 30, 20, 10, 7, 3])[0]
        tenure_years = round(np.random.exponential(scale=3.5), 1)
        tenure_years = min(tenure_years, 30.0)
        base = DEPARTMENT_BASE_SALARY[department] * LEVEL_MULTIPLIER[level]
        salary = round(base * np.random.normal(loc=1.0, scale=0.08), 2)
        performance_rating = int(np.clip(np.random.normal(loc=3.2, scale=0.9), 1, 5))
        attrition_prob = 0.35 - 0.02 * tenure_years - 0.03 * performance_rating
        attrition_prob = float(np.clip(attrition_prob, 0.03, 0.6))
        attrited = np.random.random() < attrition_prob

        rows.append(
            {
                "employee_id": employee_id,
                "name": fake.name(),
                "department": department,
                "job_level": level,
                "age": int(np.clip(np.random.normal(loc=35, scale=8), 21, 65)),
                "tenure_years": tenure_years,
                "salary": salary,
                "performance_rating": performance_rating,
                "attrited": attrited,
                "hire_date": fake.date_between(start_date="-15y", end_date="today").isoformat(),
            }
        )

    return pd.DataFrame(rows)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--rows", type=int, default=50_000, help="Number of employee records to generate")
    parser.add_argument("--seed", type=int, default=42, help="Random seed for reproducibility")
    parser.add_argument(
        "--out",
        type=Path,
        default=Path(__file__).resolve().parents[2] / "data" / "employees.csv",
        help="Output CSV path",
    )
    args = parser.parse_args()

    df = generate_employees(args.rows, seed=args.seed)
    args.out.parent.mkdir(parents=True, exist_ok=True)
    df.to_csv(args.out, index=False)
    print(f"Wrote {len(df):,} rows to {args.out}")


if __name__ == "__main__":
    main()
