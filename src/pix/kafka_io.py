"""Adaptadores de Kafka (confluent-kafka) e um barramento em processo para demo/testes."""

from __future__ import annotations

import logging
import threading

from .config import Settings
from .consumers import HANDLERS, Context, process_with_retry
from .domain import OutboxRow
from .events import RegistryUnavailable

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
            while True:
                try:
                    self._p.produce(
                        topic, key=r.key, value=r.payload,
                        headers=[("event_id", r.event_id.encode()), ("event_type", r.event_type.encode())],
                        on_delivery=lambda err, msg, s=r.seq: on_delivery(err, msg, s),
                    )
                    break
                except BufferError:  # fila local cheia: deixa o cliente esvaziar
                    self._p.poll(0.5)
        self._p.flush(30)
        return sorted(delivered)


def run_consumer(group: str, ctx: Context, stop: threading.Event) -> None:
    """Consome o tópico de pagamentos para UM grupo (ledger, notifications, aml, fraud)."""
    from confluent_kafka import Consumer, Producer, TopicPartition

    s = ctx.settings
    handler = HANDLERS[group]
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
                event = ctx.codec.decode(msg.value())  # Avro (Schema Registry) ou JSON legado
                error = process_with_retry(lambda: handler(ctx, event))
            except RegistryUnavailable as exc:
                # Não é culpa da mensagem: volta o offset e tenta de novo, sem DLT e sem commit.
                log.warning("Schema Registry indisponível (%s); nova tentativa em 2 s", exc)
                consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
                stop.wait(2)
                continue
            except (ValueError, KeyError) as exc:  # malformada ou esquema desconhecido: direto para a DLT
                error = exc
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
            event = self.ctx.codec.decode(r.payload)
            for group, handler in HANDLERS.items():
                err = process_with_retry(lambda h=handler: h(self.ctx, event), attempts=1, backoff=0)
                if err is not None:
                    self.dlt.append({"group": group, "event": event, "error": str(err)})
            ok.append(r.seq)
        return ok
