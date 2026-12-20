from __future__ import annotations

import itertools
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest
from fastapi.testclient import TestClient

from pix.api import create_app
from pix.config import Settings
from pix.consumers import Context
from pix.events import build_codec
from pix.kafka_io import InProcessPublisher
from pix.repo_memory import MemoryRepo


@pytest.fixture()
def settings() -> Settings:
    # Registry em memória: os testes passam pelo mesmo caminho Avro da produção.
    return Settings(backend="memory", schema_registry_url="mock://tests")


@pytest.fixture()
def repo(settings) -> MemoryRepo:
    r = MemoryRepo(build_codec(settings))
    r.seed_demo()
    return r


@pytest.fixture()
def ctx(repo, settings) -> Context:
    return Context(repo, settings)


@pytest.fixture()
def bus(ctx) -> InProcessPublisher:
    return InProcessPublisher(ctx)


def daytime_clock(settings: Settings):
    """14h no fuso da simulação, avançando 1 s por chamada: os testes não dependem da hora real
    (entre 20h e 6h o limite noturno rejeitaria pagamentos que os testes esperam aprovados)."""
    base = datetime(2026, 6, 15, 14, 0, tzinfo=ZoneInfo(settings.timezone))
    ticks = itertools.count()
    return lambda: (base + timedelta(seconds=next(ticks))).astimezone(timezone.utc)


@pytest.fixture()
def client(repo, settings) -> TestClient:
    return TestClient(create_app(repo=repo, settings=settings, clock=daytime_clock(settings)))


def pix_body(**over):
    body = {"payer_account_id": 1, "payee_key": "bruno@exemplo.com", "amount": "100.00"}
    body.update(over)
    return body
