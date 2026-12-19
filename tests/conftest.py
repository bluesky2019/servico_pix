from __future__ import annotations

import pytest
from fastapi.testclient import TestClient

from pix.api import create_app
from pix.config import Settings
from pix.consumers import Context
from pix.kafka_io import InProcessPublisher
from pix.repo_memory import MemoryRepo


@pytest.fixture()
def settings() -> Settings:
    return Settings(backend="memory")


@pytest.fixture()
def repo() -> MemoryRepo:
    r = MemoryRepo()
    r.seed_demo()
    return r


@pytest.fixture()
def ctx(repo, settings) -> Context:
    return Context(repo, settings)


@pytest.fixture()
def bus(ctx) -> InProcessPublisher:
    return InProcessPublisher(ctx)


@pytest.fixture()
def client(repo, settings) -> TestClient:
    return TestClient(create_app(repo=repo, settings=settings))


def pix_body(**over):
    body = {"payer_account_id": 1, "payee_key": "bruno@exemplo.com", "amount": "100.00"}
    body.update(over)
    return body
