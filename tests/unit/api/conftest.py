from __future__ import annotations

from collections.abc import Callable

import pytest
from fastapi.testclient import TestClient

from patternstudio.api.app import create_app
from patternstudio.api.settings import Settings

TOKEN = "s3cret-token-for-tests"


@pytest.fixture
def settings() -> Settings:
    return Settings(tokens=(TOKEN,))


@pytest.fixture
def client(settings: Settings) -> TestClient:
    return TestClient(create_app(settings), raise_server_exceptions=False)


@pytest.fixture
def auth() -> Callable[[str], dict[str, str]]:
    def _auth(token: str = TOKEN) -> dict[str, str]:
        return {"Authorization": f"Bearer {token}"}

    return _auth
