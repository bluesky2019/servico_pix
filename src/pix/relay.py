"""Relay do outbox: lê eventos pendentes no Oracle e publica no Kafka (polling).

Com Oracle + Kafka, o caminho recomendado é o Debezium (PIX_OUTBOX_MODE=cdc). O relay fica como
reserva (banco sem ARCHIVELOG/LogMiner) e é o que entrega os eventos na `pix demo` e nos testes.

Garantia: pelo-menos-uma-vez. Um evento só é marcado como publicado depois da confirmação
do broker; se o processo cair entre publicar e marcar, o evento sai de novo, e por isso os
consumidores são idempotentes. Rode UMA instância do relay: com várias, use um cursor com
FOR UPDATE SKIP LOCKED (FETCH FIRST não combina com FOR UPDATE na mesma consulta).
"""

from __future__ import annotations

import logging
import threading
import time
from typing import Protocol

from . import telemetry as tel
from .domain import OutboxRow

log = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish_batch(self, topic: str, rows: list[OutboxRow]) -> list[int]:
        """Publica e devolve os `seq` confirmados pelo broker."""


def relay_once(repo, publisher: Publisher, topic: str, batch_size: int = 100) -> int:
    started = time.perf_counter()
    rows = repo.fetch_unpublished(batch_size)
    if not rows:
        return 0
    delivered = publisher.publish_batch(topic, rows)
    repo.mark_published(delivered)
    tel.relay_batch_duration.record(time.perf_counter() - started)
    tel.outbox_published.add(len(delivered))
    if len(delivered) < len(rows):
        tel.outbox_unconfirmed.add(len(rows) - len(delivered))
        log.warning("%d de %d eventos não confirmados; serão reenviados", len(rows) - len(delivered), len(rows))
    return len(delivered)


def _update_pending_gauge(repo) -> None:
    try:
        tel.gauges.set("pix.outbox.pending", [(repo.pending_outbox(), {})])
    except Exception:  # noqa: BLE001 - métrica não derruba o relay
        log.debug("não foi possível contar o outbox pendente", exc_info=True)


def run_relay(repo, publisher: Publisher, topic: str, stop: threading.Event, idle_sleep: float = 0.3,
              gauge_every: float = 15.0) -> None:
    next_gauge = 0.0
    while not stop.is_set():
        if time.monotonic() >= next_gauge:
            _update_pending_gauge(repo)
            next_gauge = time.monotonic() + gauge_every
        try:
            sent = relay_once(repo, publisher, topic)
        except Exception:  # noqa: BLE001 - o relay não pode morrer por erro transitório
            log.exception("falha no relay; tentando de novo")
            sent = 0
        if sent == 0:
            stop.wait(idle_sleep)
