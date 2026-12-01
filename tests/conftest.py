import pytest
from jobqueue import JobQueue


class FakeClock:
    def __init__(self, t=1000.0):
        self.t = t
    def __call__(self):
        return self.t
    def advance(self, s):
        self.t += s


@pytest.fixture()
def clock():
    return FakeClock()


@pytest.fixture()
def q(tmp_path, clock):
    return JobQueue(str(tmp_path / "jobs.db"), clock=clock)
