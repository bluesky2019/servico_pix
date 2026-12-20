"""Métricas e tracing: o trace atravessa API -> outbox -> relay -> consumidores."""

from __future__ import annotations

import json
from datetime import datetime, timezone

from opentelemetry.trace import SpanKind

from pix.consumers import HANDLERS
from pix.kafka_io import InProcessPublisher
from pix.relay import relay_once
from pix import telemetry

from conftest import pix_body


def _pay(client, key="k-1", **body):
    r = client.post("/pix", headers={"Idempotency-Key": key}, json=pix_body(**body))
    assert r.status_code in (200, 201), r.text
    return r.json()


def test_traceparent_e_gravado_no_outbox(client, repo, otel):
    _pay(client)
    row = repo.fetch_unpublished(10)[0]
    pay_span = next(s for s in otel.finished() if s.name == "pix.pay")
    assert row.traceparent is not None
    assert row.traceparent.split("-")[1] == format(pay_span.context.trace_id, "032x")


def test_um_trace_da_api_ate_os_consumidores(client, repo, bus, settings, otel):
    body = _pay(client)
    assert relay_once(repo, bus, settings.topic) == 1

    spans = otel.finished()
    pay = next(s for s in spans if s.name == "pix.pay")
    send = next(s for s in spans if s.kind == SpanKind.PRODUCER)
    consumers = [s for s in spans if s.kind == SpanKind.CONSUMER]

    assert {s.context.trace_id for s in [pay, send, *consumers]} == {pay.context.trace_id}
    assert send.parent.span_id == pay.context.span_id
    assert len(consumers) == len(HANDLERS)
    assert all(c.parent.span_id == send.context.span_id for c in consumers)
    assert all(c.attributes["pix.end_to_end_id"] == body["end_to_end_id"] for c in consumers)
    # Span HTTP do FastAPI é o pai do pix.pay (instrumentação automática)
    server = [s for s in spans if s.kind == SpanKind.SERVER and s.context.trace_id == pay.context.trace_id]
    assert server and pay.parent is not None


def test_span_nao_leva_chave_pix_nem_valor(client, repo, bus, settings, otel):
    _pay(client)
    relay_once(repo, bus, settings.topic)
    for s in otel.finished():
        values = " ".join(str(v) for v in (s.attributes or {}).values())
        assert "bruno@exemplo.com" not in values
        assert "100.00" not in values


def test_metricas_do_ramo_sincrono(client, otel):
    before = otel.total("pix.payments", status="ACSC")
    before_err = otel.total("pix.payments", status="ERROR")
    _pay(client, key="m-1")
    client.post("/pix", headers={"Idempotency-Key": "m-2"}, json=pix_body(payee_key="nao@existe"))
    assert otel.total("pix.payments", status="ACSC") == before + 1
    assert otel.total("pix.payments", status="ERROR") == before_err + 1
    assert otel.total("pix.payments", status="ERROR", error_type="internal") == 0
    assert otel.total("pix.payment.duration") >= 2


def test_metricas_dos_consumidores_e_do_modelo(client, repo, bus, settings, otel):
    lag = otel.total("pix.event.lag", group="fraud")
    ok = otel.total("pix.consumer.events", group="ledger", outcome="ok")
    scores = otel.total("pix.ai.risk_score")
    published = otel.total("pix.outbox.published")
    _pay(client, key="c-1")
    relay_once(repo, bus, settings.topic)
    assert otel.total("pix.event.lag", group="fraud") == lag + 1
    assert otel.total("pix.consumer.events", group="ledger", outcome="ok") == ok + 1
    assert otel.total("pix.ai.risk_score") == scores + 1
    assert otel.total("pix.outbox.published") == published + 1


def test_falha_no_consumidor_conta_como_dlt_e_marca_o_span(client, repo, ctx, settings, otel, monkeypatch):
    def boom(_ctx, _ev):
        raise RuntimeError("falha simulada")

    monkeypatch.setitem(HANDLERS, "notifications", boom)
    before = otel.total("pix.consumer.events", group="notifications", outcome="dlt")
    bus = InProcessPublisher(ctx)
    _pay(client, key="d-1")
    relay_once(repo, bus, settings.topic)
    assert len(bus.dlt) == 1
    assert otel.total("pix.consumer.events", group="notifications", outcome="dlt") == before + 1
    failed = [s for s in otel.finished() if s.name.endswith(" notifications")]
    assert failed and not failed[0].status.is_ok


def test_decisao_guarda_os_atributos_do_modelo(client, repo, bus, settings, otel):
    _pay(client, key="f-1")
    relay_once(repo, bus, settings.topic)
    d = repo.decisions_since(datetime(2000, 1, 1, tzinfo=timezone.utc))
    assert d and set(d[0]["features"]) == {"amount", "is_night", "amount_ratio", "recent_count", "new_payee"}
    json.dumps(d[0]["features"])  # serializável (vai para CLOB JSON no Oracle)


def test_resolver_alerta_conta_o_rotulo(client, repo, bus, settings, otel):
    _pay(client, key="r-1", amount="60000.00", payee_key="carla@exemplo.com")  # R_HIGH_VALUE abre alerta
    relay_once(repo, bus, settings.topic)
    alert = client.get("/alerts").json()[0]
    before = otel.total("pix.ai.alerts.resolved", decision="FALSE_POSITIVE")
    r = client.post(f"/alerts/{alert['id']}/resolve", json={"decision": "FALSE_POSITIVE", "analyst": "ana"})
    assert r.status_code == 200
    assert otel.total("pix.ai.alerts.resolved", decision="FALSE_POSITIVE") == before + 1


def test_traceparent_dos_cabecalhos_kafka():
    tp = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
    assert telemetry.traceparent_from_headers([("event_id", b"x"), ("traceparent", tp.encode())]) == tp
    assert telemetry.traceparent_from_headers(None) is None


def test_sem_sdk_nada_quebra_e_sem_trace_nao_ha_traceparent():
    # Fora de um span ativo não há contexto para propagar.
    assert telemetry.current_traceparent() is None
