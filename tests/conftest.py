import os
import sys

import pytest
from hypothesis import HealthCheck, settings

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "src"))

settings.register_profile("default", max_examples=60, deadline=None,
                          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
settings.register_profile("thorough", max_examples=400, deadline=None,
                          suppress_health_check=[HealthCheck.too_slow, HealthCheck.data_too_large])
settings.load_profile(os.environ.get("HYPOTHESIS_PROFILE", "default"))


@pytest.fixture
def clock():
    from workflow_fabric.clock import ManualClock
    return ManualClock(1_000_000.0)


@pytest.fixture
def server(tmp_path):
    from tests.http_helpers import ServerEnv
    env = ServerEnv(str(tmp_path))
    yield env
    env.close()
