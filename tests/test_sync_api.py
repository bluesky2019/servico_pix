"""Ramo síncrono: validação, idempotência e consistência de saldo."""

from __future__ import annotations

import threading
from decimal import Decimal

from conftest import pix_body


def test_pix_liquidado_move_saldo_e_gera_evento(client, repo):
    r = client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "k1"})
    assert r.status_code == 201
    assert r.json()["status"] == "ACSC"
    assert repo.balance(1) == Decimal("199900.00")
    assert repo.balance(2) == Decimal("30100.00")
    assert repo.pending_outbox() == 1  # o evento nasce junto com o débito


def test_sem_idempotency_key_retorna_400_problem_json(client):
    r = client.post("/pix", json=pix_body())
    assert r.status_code == 400
    assert r.headers["content-type"].startswith("application/problem+json")


def test_reenvio_com_mesma_chave_nao_duplica(client, repo):
    h = {"Idempotency-Key": "mesma"}
    first = client.post("/pix", json=pix_body(), headers=h)
    again = client.post("/pix", json=pix_body(), headers=h)
    assert again.status_code == 200
    assert again.headers["Idempotent-Replayed"] == "true"
    assert again.json()["end_to_end_id"] == first.json()["end_to_end_id"]
    assert repo.balance(1) == Decimal("199900.00")  # debitou uma vez só
    assert repo.pending_outbox() == 1


def test_mesma_chave_com_corpo_diferente_retorna_422(client):
    h = {"Idempotency-Key": "k"}
    client.post("/pix", json=pix_body(), headers=h)
    r = client.post("/pix", json=pix_body(amount="101.00"), headers=h)
    assert r.status_code == 422


def test_saldo_insuficiente_e_rejeitado_sem_mover_dinheiro(client, repo):
    r = client.post("/pix", json=pix_body(payer_account_id=4, payee_key="ana@exemplo.com", amount="5000.00"),
                    headers={"Idempotency-Key": "x"})
    assert r.json()["status"] == "RJCT" and r.json()["reason"] == "INSUFFICIENT_FUNDS"
    assert repo.balance(4) == Decimal("800.00")


def test_chave_inexistente_404_e_mesma_conta_422(client):
    assert client.post("/pix", json=pix_body(payee_key="nao@existe.com"), headers={"Idempotency-Key": "a"}).status_code == 404
    assert client.post("/pix", json=pix_body(payer_account_id=2), headers={"Idempotency-Key": "b"}).status_code == 422


def test_valor_invalido_422(client):
    for bad in ("0", "-5", "10.999"):
        r = client.post("/pix", json=pix_body(amount=bad), headers={"Idempotency-Key": f"v{bad}"})
        assert r.status_code == 422, bad


def test_limite_noturno_rejeita(repo, settings):
    from datetime import datetime, timezone

    from pix.domain import PixRequest
    from pix.service import PixService

    # 23h em Brasília = 02h UTC do dia seguinte
    night = datetime(2026, 12, 19, 2, 0, tzinfo=timezone.utc)
    svc = PixService(repo, settings, clock=lambda: night)
    p = svc.pay(PixRequest(**pix_body(amount="1500.00")), "n1", "c1")
    assert p.status == "RJCT" and p.reason == "NIGHT_LIMIT_EXCEEDED"
    ok = svc.pay(PixRequest(**pix_body(amount="900.00")), "n2", "c2")
    assert ok.status == "ACSC"


def test_concorrencia_mesma_chave_debita_uma_vez(repo, settings):
    from pix.domain import PixRequest
    from pix.service import PixService

    svc = PixService(repo, settings)
    results = []

    def go():
        results.append(svc.pay(PixRequest(**pix_body()), "corrida", "c"))

    threads = [threading.Thread(target=go) for _ in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len({r.end_to_end_id for r in results}) == 1
    assert repo.balance(1) == Decimal("199900.00")
