from __future__ import annotations

import pytest

@pytest.fixture(scope="session", autouse=True)
def require_server(nexo_server):
    yield
