import pytest

from pyspark_jobs.spark_session import get_spark


@pytest.fixture(scope="session")
def spark():
    session = get_spark("hr-bigdata-lab-tests")
    yield session
    session.stop()
