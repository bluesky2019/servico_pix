"""Funções auxiliares dos testes de integração."""

from __future__ import annotations

import itertools
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo


def wait_until(predicate, timeout: float = 60, interval: float = 0.5, what: str = "condição"):
    deadline = time.monotonic() + timeout
    while True:
        value = predicate()
        if value:
            return value
        if time.monotonic() > deadline:
            raise AssertionError(f"tempo esgotado ({timeout:.0f}s) esperando {what}")
        time.sleep(interval)


def daytime_clock(tz: str = "America/Sao_Paulo"):
    """14h no fuso da simulação: o limite noturno (20h–6h) não interfere nos testes."""
    base = datetime(2026, 6, 15, 14, 0, tzinfo=ZoneInfo(tz))
    ticks = itertools.count()
    return lambda: (base + timedelta(seconds=next(ticks))).astimezone(timezone.utc)


def pix_body(**over):
    body = {"payer_account_id": 1, "payee_key": "bruno@exemplo.com", "amount": "100.00"}
    body.update(over)
    return body


def scalar(repo, sql: str, **binds):
    with repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.execute(sql, binds)
        return cur.fetchone()[0]

