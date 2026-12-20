"""Ramo síncrono no Oracle: transação única (pagamento + saldos + outbox), idempotência e travas."""

from __future__ import annotations

import json
import threading
from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal

import pytest

from pix.domain import PixRequest
from pix.service import PixService

from .helpers import daytime_clock, pix_body, scalar

pytestmark = pytest.mark.integration


def _balance(repo, account_id: int) -> Decimal:
    return scalar(repo, "SELECT balance FROM accounts WHERE id = :i", i=account_id)


def test_pagamento_aprovado_debita_credita_e_grava_outbox(api, repo):
    r = api.post("/pix", json=pix_body(amount="150.25"), headers={"Idempotency-Key": "k-ok"})
    assert r.status_code == 201, r.text
    e2e = r.json()["end_to_end_id"]
    assert r.json()["status"] == "ACSC"

    assert _balance(repo, 1) == Decimal("199849.75")  # NUMBER volta como Decimal, sem float
    assert _balance(repo, 2) == Decimal("30150.25")
    assert scalar(repo, "SELECT settled_at FROM payments WHERE end_to_end_id = :e", e=e2e) is not None

    rows = repo.fetch_unpublished(10)
    assert len(rows) == 1
    event = json.loads(rows[0].payload)
    assert rows[0].event_type == event["type"] == "pix.payment.settled"
    assert rows[0].key == "1"  # chave da mensagem = conta pagadora (ordem por pagador)
    assert event["data"] == {"end_to_end_id": e2e, "status": "ACSC", "reason": None,
                             "payer_account_id": 1, "payee_account_id": 2,
                             "payee_key": "bruno@exemplo.com", "amount": "150.25"}
    assert api.get(f"/pix/{e2e}").json()["status"] == "ACSC"


def test_saldo_insuficiente_rejeita_sem_mexer_nos_saldos(api, repo):
    r = api.post("/pix", json=pix_body(payer_account_id=4, payee_key="ana@exemplo.com", amount="900.00"),
                 headers={"Idempotency-Key": "k-pobre"})
    assert r.json()["status"] == "RJCT" and r.json()["reason"] == "INSUFFICIENT_FUNDS"
    assert _balance(repo, 4) == Decimal("800.00")
    assert _balance(repo, 1) == Decimal("200000.00")
    assert json.loads(repo.fetch_unpublished(10)[0].payload)["type"] == "pix.payment.rejected"


def test_repeticao_com_a_mesma_chave_nao_paga_duas_vezes(api, repo):
    first = api.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k-rep"})
    again = api.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k-rep"})
    assert first.status_code == 201 and again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["end_to_end_id"] == first.json()["end_to_end_id"]
    assert _balance(repo, 1) == Decimal("199900.00")
    assert scalar(repo, "SELECT COUNT(*) FROM outbox") == 1


def test_mesma_chave_com_outro_corpo_e_conflito(api, repo):
    api.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k-conf"})
    r = api.post("/pix", json=pix_body(amount="999.00"), headers={"Idempotency-Key": "k-conf"})
    assert r.status_code == 422
    assert scalar(repo, "SELECT COUNT(*) FROM payments") == 1


def test_pagamentos_concorrentes_nao_deixam_saldo_negativo(repo, base_settings):
    """20 Pix de R$ 100 ao mesmo tempo de uma conta com R$ 800: só 8 passam (FOR UPDATE)."""
    service = PixService(repo, base_settings, clock=_locked(daytime_clock()))
    start = threading.Barrier(20)

    def pay(i: int) -> str:
        start.wait()
        req = PixRequest(payer_account_id=4, payee_key="carla@exemplo.com", amount=Decimal("100.00"))
        return service.pay(req, f"k-conc-{i}", f"corr-{i}").status

    with ThreadPoolExecutor(20) as pool:
        statuses = list(pool.map(pay, range(20)))

    assert statuses.count("ACSC") == 8 and statuses.count("RJCT") == 12
    assert _balance(repo, 4) == Decimal("0.00")
    assert _balance(repo, 3) == Decimal("5800.00")
    assert scalar(repo, "SELECT COUNT(*) FROM outbox") == 20  # todo pagamento gera evento


def test_transferencias_cruzadas_nao_dao_deadlock(repo, base_settings):
    """A paga B e B paga A ao mesmo tempo: as contas são travadas em ordem de id."""
    service = PixService(repo, base_settings, clock=_locked(daytime_clock()))
    start = threading.Barrier(20)

    def pay(i: int) -> str:
        start.wait()
        payer, key = (1, "bruno@exemplo.com") if i % 2 else (2, "ana@exemplo.com")
        req = PixRequest(payer_account_id=payer, payee_key=key, amount=Decimal("10.00"))
        return service.pay(req, f"k-x-{i}", f"corr-{i}").status

    with ThreadPoolExecutor(20) as pool:
        assert list(pool.map(pay, range(20))) == ["ACSC"] * 20
    assert _balance(repo, 1) + _balance(repo, 2) == Decimal("230000.00")


def _locked(clock):
    """O relógio de teste usa itertools.count, que não é seguro entre threads."""
    lock = threading.Lock()

    def tick():
        with lock:
            return clock()

    return tick
