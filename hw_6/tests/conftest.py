import pytest

@pytest.fixture(scope="session")
def spark():
    from src.runtime import session
    s = session(master="local[2]", partitions=2, event_log=False)
    yield s
    s.stop()
