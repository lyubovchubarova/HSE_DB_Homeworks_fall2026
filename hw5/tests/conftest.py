import pytest


@pytest.fixture(scope="session")
def spark():
    from src.runtime import session
    spark = session(threads=2)
    yield spark
    spark.stop()
