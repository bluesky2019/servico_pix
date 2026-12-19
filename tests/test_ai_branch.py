"""Ramo de IA: o modelo propõe, a política determinística decide, tudo é auditado."""

from __future__ import annotations

from dataclasses import replace
from decimal import Decimal

from conftest import pix_body

from pix.ai.features import Features
from pix.ai.model import RiskModel
from pix.ai.policy import POLICY_VERSION, decide
from pix.ai.summary import Summarizer, template_summary
from pix.consumers import Context
from pix.kafka_io import InProcessPublisher
from pix.relay import relay_once

NORMAL = Features(amount=120.0, is_night=False, amount_ratio=1.0, recent_count=0, new_payee=False)
ANOMALO = Features(amount=9500.0, is_night=True, amount_ratio=40.0, recent_count=6, new_payee=True)


def test_modelo_ordena_anomalo_acima_do_normal():
    m = RiskModel()
    assert m.score(NORMAL) < 0.5 < m.score(ANOMALO)


def test_regra_dura_vale_com_modelo_desligado(settings):
    res = decide(settings, NORMAL, Decimal("75000.00"), risk=None)
    assert res.priority == "HIGH" and "R_HIGH_VALUE" in res.reasons and "AI_DISABLED" in res.reasons


def test_politica_nunca_tem_acao_de_bloqueio(settings):
    for risk in (None, 0.0, 0.7, 0.99):
        for amount in ("10.00", "99999.00"):
            assert decide(settings, ANOMALO, Decimal(amount), risk).action in {"NONE", "OPEN_ALERT"}


def test_pix_normal_nao_abre_alerta(client, repo, ctx):
    client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "n"})
    relay_once(repo, InProcessPublisher(ctx), "t")
    assert repo.decisions[0]["action"] == "NONE" and repo.list_decisions(only_alerts=True) == []


def test_valor_alto_abre_alerta_auditavel_e_exige_revisao_humana(client, repo, ctx):
    client.post("/pix", json=pix_body(payer_account_id=5, payee_key="ana@exemplo.com", amount="75000.00"),
                headers={"Idempotency-Key": "alto"})
    relay_once(repo, InProcessPublisher(ctx), "t")
    d = repo.decisions[0]
    assert d["action"] == "OPEN_ALERT" and d["priority"] == "HIGH"
    assert d["policy_version"] == POLICY_VERSION and d["model_version"]
    assert d["review_status"] == "PENDING_REVIEW"
    assert len(repo.aml_flags) == 1  # PLD (regra determinística) também sinaliza
    assert repo.balance(5) == Decimal("425000.00")  # a IA não bloqueou nem estornou nada


def test_revisao_humana_resolve_uma_vez(client, repo, ctx):
    client.post("/pix", json=pix_body(payer_account_id=5, payee_key="ana@exemplo.com", amount="75000.00"),
                headers={"Idempotency-Key": "alto"})
    relay_once(repo, InProcessPublisher(ctx), "t")
    body = {"decision": "FALSE_POSITIVE", "analyst": "maria"}
    assert client.post("/alerts/1/resolve", json=body).status_code == 200
    assert client.post("/alerts/1/resolve", json=body).status_code == 404


def test_kill_switch_desliga_modelo_mas_mantem_regras(client, repo, settings):
    ctx_off = Context(repo, replace(settings, ai_enabled=False))
    client.post("/pix", json=pix_body(payer_account_id=5, payee_key="ana@exemplo.com", amount="75000.00"),
                headers={"Idempotency-Key": "ks"})
    relay_once(repo, InProcessPublisher(ctx_off), "t")
    d = repo.decisions[0]
    assert d["risk_score"] is None and d["model_version"] == "disabled" and "R_HIGH_VALUE" in d["reasons"]


class _LlmQuebrado:
    class messages:  # noqa: N801
        @staticmethod
        def create(**_kw):
            raise TimeoutError("sem rede")


class _LlmFalso:
    class _Bloco:
        type, text = "text", "Resumo gerado."

    class messages:  # noqa: N801
        @staticmethod
        def create(**kw):
            assert "descrição" not in kw["messages"][0]["content"]
            return type("R", (), {"content": [_LlmFalso._Bloco()]})()


def test_resumo_llm_cai_no_template_quando_falha(settings):
    s = Summarizer(replace(settings, llm_summary_enabled=True), client=_LlmQuebrado())
    text, source, digest = s.summarize(ANOMALO, 0.9, ["M_SCORE_HIGH"])
    assert source == "template" and text == template_summary(ANOMALO, 0.9, ["M_SCORE_HIGH"]) and digest


def test_resumo_llm_registra_hash_do_prompt(settings):
    s = Summarizer(replace(settings, llm_summary_enabled=True), client=_LlmFalso())
    text, source, digest = s.summarize(ANOMALO, 0.9, ["M_SCORE_HIGH"])
    assert source == "llm" and text == "Resumo gerado." and len(digest) == 64
