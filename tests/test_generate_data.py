from pyspark_jobs.generate_data import DEPARTMENTS, JOB_LEVELS, generate_employees


def test_generate_employees_row_count():
    df = generate_employees(200, seed=1)
    assert len(df) == 200


def test_generate_employees_columns():
    df = generate_employees(10, seed=1)
    expected = {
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
    }
    assert expected.issubset(df.columns)


def test_generate_employees_value_domains():
    df = generate_employees(500, seed=2)
    assert df["department"].isin(DEPARTMENTS).all()
    assert df["job_level"].isin(JOB_LEVELS).all()
    assert (df["salary"] > 0).all()
    assert df["performance_rating"].between(1, 5).all()


def test_generate_employees_is_reproducible():
    df1 = generate_employees(100, seed=7)
    df2 = generate_employees(100, seed=7)
    assert df1.equals(df2)
