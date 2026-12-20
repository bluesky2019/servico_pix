"""Ramo assíncrono de ponta a ponta: Oracle -> relay -> Kafka -> consumidores -> Oracle."""

from __future__ import annotations

import json
import threading
import uuid

import pytest
from confluent_kafka import Consumer, Producer

from pix.consumers import HANDLERS, Context
from pix.kafka_io import KafkaPublisher, run_consumer
from pix.relay import relay_once

from .helpers import pix_body, scalar, wait_until

pytestmark = pytest.mark.integration


def _read(bootstrap: str, topic: str, n: int, timeout: float = 30) -> list:
    consumer = Consumer({"bootstrap.servers": bootstrap, "group.id": f"it-{uuid.uuid4().hex}",
                         "auto.offset.reset": "earliest", "enable.auto.commit": False})
    consumer.subscribe([topic])
    msgs: list = []
    try:
        def got_all():
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                msgs.append(msg)
            return len(msgs) >= n
        wait_until(got_all, timeout, interval=0, what=f"{n} mensagem(ns) em {topic}")
    finally:
        consumer.close()
    return msgs


@pytest.fixture()
def consumers(repo, settings):
    """Os 4 grupos de consumidores (ledger, notifications, aml, fraud), como no `pix consumers`."""
    stop = threading.Event()
    ctx = Context(repo, settings)
    threads = [threading.Thread(target=run_consumer, args=(g, ctx, stop), daemon=True) for g in HANDLERS]
    for t in threads:
        t.start()
    yield
    stop.set()
    for t in threads:
        t.join(15)


def test_relay_publica_no_kafka_com_chave_e_cabecalhos(api, repo, settings):
    e2e = api.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k-kafka"}).json()["end_to_end_id"]
    publisher = KafkaPublisher(settings)

    assert relay_once(repo, publisher, settings.topic) == 1
    assert relay_once(repo, publisher, settings.topic) == 0  # já marcado como publicado
    assert scalar(repo, "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL") == 0

    (msg,) = _read(settings.kafka_bootstrap, settings.topic, 1)
    event = json.loads(msg.value())
    headers = dict(msg.headers())
    assert msg.key() == b"1"
    assert headers["event_type"] == b"pix.payment.settled"
    assert headers["event_id"].decode() == event["event_id"]
    assert event["data"]["end_to_end_id"] == e2e


def test_eventos_do_mesmo_pagador_chegam_em_ordem(api, repo, settings):
    keys = [f"k-ordem-{i}" for i in range(10)]
    e2es = [api.post("/pix", json=pix_body(amount=f"{i + 1}.00"), headers={"Idempotency-Key": k})
            .json()["end_to_end_id"] for i, k in enumerate(keys)]
    relay_once(repo, KafkaPublisher(settings), settings.topic)

    msgs = _read(settings.kafka_bootstrap, settings.topic, 10)
    assert len({m.partition() for m in msgs}) == 1  # mesma chave -> mesma partição
    assert [json.loads(m.value())["data"]["end_to_end_id"] for m in msgs] == e2es


def test_consumidores_gravam_efeitos_no_oracle(api, repo, settings, consumers):
    api.post("/pix", json=pix_body(amount="60000.00"), headers={"Idempotency-Key": "k-e2e"})  # dispara PLD
    api.post("/pix", json=pix_body(payer_account_id=4, payee_key="ana@exemplo.com", amount="5000.00"),
             headers={"Idempotency-Key": "k-e2e-rjct"})
    assert relay_once(repo, KafkaPublisher(settings), settings.topic) == 2

    # processed_events só ganha linha quando o consumidor tem efeito: aprovado = 4 (ledger,
    # notifications, aml, fraud); rejeitado = 1 (só a notificação ao pagador).
    wait_until(lambda: scalar(repo, "SELECT COUNT(*) FROM processed_events") == 5, 90,
               what="efeitos dos 2 eventos")
    assert scalar(repo, "SELECT COUNT(*) FROM ledger_entries") == 2  # só o aprovado lança
    assert scalar(repo, "SELECT COUNT(*) FROM notifications") == 3  # 2 do aprovado + 1 do rejeitado
    assert scalar(repo, "SELECT rule_code FROM aml_flags") == "AML_HIGH_VALUE"
    assert scalar(repo, "SELECT COUNT(*) FROM ai_decisions") == 1


def test_reentrega_do_mesmo_evento_nao_duplica_efeitos(api, repo, settings, consumers):
    """Pelo-menos-uma-vez: o relay cai entre publicar e marcar, e o evento sai de novo."""
    api.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k-dup"})
    publisher = KafkaPublisher(settings)
    relay_once(repo, publisher, settings.topic)
    # R$ 100 aprovado: ledger, notifications e fraud gravam; aml não tem efeito abaixo do limite.
    wait_until(lambda: scalar(repo, "SELECT COUNT(*) FROM processed_events") == 3, 90,
               what="primeira entrega")

    with repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.execute("UPDATE outbox SET published_at = NULL")  # simula a queda antes do mark_published
        conn.commit()
    assert relay_once(repo, publisher, settings.topic) == 1
    _read(settings.kafka_bootstrap, settings.topic, 2)  # as duas cópias estão no tópico

    # Espera os grupos passarem da segunda cópia (offset commitado) e confere que nada dobrou.
    wait_until(lambda: _committed_everywhere(settings, 2), 60, what="commit da segunda cópia")
    assert scalar(repo, "SELECT COUNT(*) FROM ledger_entries") == 2
    assert scalar(repo, "SELECT COUNT(*) FROM notifications") == 2
    assert scalar(repo, "SELECT COUNT(*) FROM ai_decisions") == 1
    assert scalar(repo, "SELECT COUNT(*) FROM processed_events") == 3


def test_mensagem_malformada_vai_para_a_dlt(settings, consumers):
    producer = Producer({"bootstrap.servers": settings.kafka_bootstrap})
    producer.produce(settings.topic, key=b"9", value=b"isto nao e json")
    producer.flush(10)

    dlt = _read(settings.kafka_bootstrap, settings.dlt_topic, 4)  # uma cópia por grupo
    assert {dict(m.headers())["consumer"].decode() for m in dlt} == set(HANDLERS)
    assert all(m.value() == b"isto nao e json" for m in dlt)


def _committed_everywhere(settings, expected_total: int) -> bool:
    """Soma dos offsets commitados de cada grupo no tópico == mensagens esperadas."""
    from confluent_kafka import TopicPartition

    probe = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": "it-probe"})
    try:
        parts = probe.list_topics(settings.topic, timeout=10).topics[settings.topic].partitions
        for group in HANDLERS:
            c = Consumer({"bootstrap.servers": settings.kafka_bootstrap, "group.id": f"pix-{group}"})
            try:
                committed = c.committed([TopicPartition(settings.topic, p) for p in parts], timeout=10)
            finally:
                c.close()
            if sum(max(tp.offset, 0) for tp in committed) < expected_total:
                return False
        return True
    finally:
        probe.close()
