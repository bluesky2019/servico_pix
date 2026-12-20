"""Adaptadores de Kafka (confluent-kafka) e um barramento em processo para demo/testes."""

from __future__ import annotations

import json
import logging
import threading

from . import telemetry as tel
from .config import Settings
from .consumers import HANDLERS, Context, process_event
from .domain import OutboxRow

log = logging.getLogger(__name__)


class KafkaPublisher:
    """Produtor idempotente com acks=all (sem duplicar por retry de rede nem perder ordem por partição)."""

    def __init__(self, settings: Settings) -> None:
        from confluent_kafka import Producer

        self._p = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "client.id": "pix-relay",
            "enable.idempotence": True,
            "acks": "all",
            "linger.ms": 5,
        })

    def publish_batch(self, topic: str, rows: list[OutboxRow]) -> list[int]:
        delivered: set[int] = set()

        def on_delivery(err, _msg, seq: int) -> None:
            if err is None:
                delivered.add(seq)
            else:
                log.error("entrega falhou (seq=%s): %s", seq, err)

        for r in rows:
            with tel.producer_span(topic, r.event_id, r.traceparent) as traceparent:
                headers = [("event_id", r.event_id.encode()), ("event_type", r.event_type.encode())]
                if traceparent:
                    headers.append(("traceparent", traceparent.encode()))
                while True:
                    try:
                        self._p.produce(
                            topic, key=r.key, value=r.payload.encode("utf-8"), headers=headers,
                            on_delivery=lambda err, msg, s=r.seq: on_delivery(err, msg, s),
                        )
                        break
                    except BufferError:  # fila local cheia: deixa o cliente esvaziar
                        self._p.poll(0.5)
        self._p.flush(30)
        return sorted(delivered)


def run_consumer(group: str, ctx: Context, stop: threading.Event) -> None:
    """Consome o tópico de pagamentos para UM grupo (ledger, notifications, aml, fraud)."""
    from confluent_kafka import Consumer, Producer

    s = ctx.settings
    consumer = Consumer({
        "bootstrap.servers": s.kafka_bootstrap,
        "group.id": f"pix-{group}",
        "enable.auto.commit": False,  # commit manual, só depois de processar
        "auto.offset.reset": "earliest",
    })
    dlt = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True})
    consumer.subscribe([s.topic])
    log.info("consumidor '%s' ouvindo %s", group, s.topic)
    try:
        while not stop.is_set():
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error("erro do Kafka: %s", msg.error())
                continue
            error: Exception | None
            try:
                event = json.loads(msg.value())
                if not isinstance(event, dict):
                    raise ValueError("evento não é um objeto JSON")
                error = process_event(group, ctx, event, tel.traceparent_from_headers(msg.headers()))
            except (ValueError, KeyError) as exc:  # mensagem malformada: vai direto para a DLT
                error = exc
                tel.consumer_events.add(1, {"group": group, "event_type": "", "outcome": "malformed"})
            if error is not None:
                dlt.produce(s.dlt_topic, key=msg.key(), value=msg.value(),
                            headers=[("error", str(error)[:200].encode()), ("consumer", group.encode())])
                dlt.flush(10)
                log.error("evento enviado à DLT (%s): %s", group, error)
            consumer.commit(message=msg, asynchronous=False)  # pelo-menos-uma-vez
    finally:
        consumer.close()


class InProcessPublisher:
    """Substitui o Kafka em `pix demo` e nos testes: entrega a cada grupo, em ordem, na mesma thread."""

    def __init__(self, ctx: Context, fail_seqs: set[int] | None = None) -> None:
        self.ctx, self.fail_seqs = ctx, fail_seqs or set()
        self.dlt: list[dict] = []

    def publish_batch(self, topic: str, rows: list[OutboxRow]) -> list[int]:
        ok: list[int] = []
        for r in rows:
            if r.seq in self.fail_seqs:
                continue
            event = json.loads(r.payload)
            with tel.producer_span(topic, r.event_id, r.traceparent) as traceparent:
                pass  # o envio é instantâneo aqui; o span marca o ponto em que o relay pegou o evento
            for group in HANDLERS:
                err = process_event(group, self.ctx, event, traceparent, attempts=1, backoff=0)
                if err is not None:
                    self.dlt.append({"group": group, "event": event, "error": str(err)})
            ok.append(r.seq)
        return ok
