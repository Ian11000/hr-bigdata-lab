from pyspark_jobs.attrition_analysis import (
    add_tenure_bucket,
    attrition_by_department,
    clean_employees,
)


def make_raw_df(spark):
    data = [
        (1, "Alice", "Engineering", "Junior", 25, 0.5, 90000.0, 4, True, "2023-01-01"),
        (2, "Bob", "Engineering", "Senior", 40, 6.0, 140000.0, 5, False, "2018-01-01"),
        (3, "Carol", "Sales", "Mid", 30, 2.0, 70000.0, 3, True, "2022-01-01"),
        (4, "Dave", "Sales", "Mid", 32, 2.5, -5.0, 2, False, "2021-01-01"),  # invalid salary
        (1, "Alice", "Engineering", "Junior", 25, 0.5, 90000.0, 4, True, "2023-01-01"),  # dup
    ]
    columns = [
        "employee_id",
        "name",
        "department",
        "job_level",
        "age",
        "tenure_years",
        "salary",
        "performance_rating",
        "attrited",
        "hire_date",
    ]
    return spark.createDataFrame(data, columns)


def test_clean_employees_dedupes_and_filters(spark):
    raw = make_raw_df(spark)
    clean = clean_employees(raw)
    rows = clean.collect()
    assert len(rows) == 3
    assert all(r.salary > 0 for r in rows)
    assert len({r.employee_id for r in rows}) == 3


def test_add_tenure_bucket(spark):
    raw = make_raw_df(spark)
    clean = clean_employees(raw)
    bucketed = add_tenure_bucket(clean)
    buckets = {r.employee_id: r.tenure_bucket for r in bucketed.collect()}
    assert buckets[1] == "<1yr"
    assert buckets[2] == "5-10yr"
    assert buckets[3] == "1-3yr"


def test_attrition_by_department(spark):
    raw = make_raw_df(spark)
    clean = clean_employees(raw)
    result = {r.department: r.attrition_rate for r in attrition_by_department(clean).collect()}
    assert result["Engineering"] == 0.5
    assert result["Sales"] == 1.0
