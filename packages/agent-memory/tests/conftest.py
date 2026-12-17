import os
import uuid

import pytest

from thelake_memory import Store


@pytest.fixture(
    params=["sqlite"] + (["postgres"] if os.getenv("MEMORY_TEST_POSTGRES") else [])
)
def store(request, tmp_path):
    url = (
        os.environ["MEMORY_TEST_POSTGRES"]
        if request.param == "postgres"
        else f"sqlite:///{tmp_path}/test.db"
    )
    s = Store(url, uuid.uuid4().hex)
    yield s
    s.close()
