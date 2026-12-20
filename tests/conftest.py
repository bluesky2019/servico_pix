from __future__ import annotations

import itertools
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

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


class Otel:
    """Exportadores em memória do OpenTelemetry (um provedor global por processo de teste)."""

    def __init__(self, spans, reader) -> None:
        self.spans, self.reader = spans, reader

    def finished(self):
        return self.spans.get_finished_spans()

    def points(self, name: str) -> list:
        data = self.reader.get_metrics_data()
        out = []
        for rm in data.resource_metrics if data else ():
            for sm in rm.scope_metrics:
                for m in sm.metrics:
                    if m.name == name:
                        out.extend(m.data.data_points)
        return out

    def total(self, name: str, **attrs) -> float:
        """Soma (contador) ou contagem (histograma) dos pontos cujos atributos batem com `attrs`."""
        n = 0.0
        for p in self.points(name):
            if all(p.attributes.get(k) == v for k, v in attrs.items()):
                n += getattr(p, "value", None) if hasattr(p, "value") else p.count
        return n


@pytest.fixture(scope="session")
def _otel_session():
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    from pix import telemetry

    spans, reader = InMemorySpanExporter(), InMemoryMetricReader()
    assert telemetry.configure("pix-test", span_exporter=spans, metric_reader=reader)
    return Otel(spans, reader)


@pytest.fixture()
def otel(_otel_session):
    _otel_session.spans.clear()  # métricas são cumulativas: compare antes e depois (Otel.total)
    return _otel_session
