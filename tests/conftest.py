import pytest
from adp.engine import get_spark


@pytest.fixture(scope="session")
def spark():
    s = get_spark("adp-tests", master="local[2]")
    yield s
    s.stop()
