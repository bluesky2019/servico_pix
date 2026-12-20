"""Avaliação contínua do modelo: PSI, AUC, precisão pelos rótulos dos analistas e o gate offline."""

from __future__ import annotations

import random
from datetime import datetime, timedelta, timezone

import pytest

from pix.__main__ import main
from pix.ai import evaluation as ev
from pix.ai.model import RiskModel
from pix.kafka_io import InProcessPublisher
from pix.relay import relay_once

from conftest import pix_body

NOW = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="module")
def model():
    return RiskModel()


@pytest.fixture(scope="module")
def baseline(model):
    return ev.synthetic_baseline(model)


def _decision(score, features, action="NONE", review="NOT_REQUIRED", reasons=(), age_h=1.0, priority=None):
    return {"risk_score": score, "features": features, "action": action, "review_status": review,
            "reasons": list(reasons), "priority": priority or ("MEDIUM" if action == "OPEN_ALERT" else "NONE"),
            "model_version": "iforest-synth-v1", "created_at": NOW - timedelta(hours=age_h)}


def _like_baseline(baseline, n=400, seed=3):
    rnd = random.Random(seed)
    idx = [rnd.randrange(len(baseline.scores)) for _ in range(n)]
    return [_decision(baseline.scores[i], baseline.features[i]) for i in idx]


def test_psi_de_distribuicoes_iguais_e_quase_zero():
    rnd = random.Random(1)
    a = [rnd.random() for _ in range(5000)]
    b = [rnd.random() for _ in range(5000)]
    assert ev.psi(a, b, ev.SCORE_EDGES) < 0.01


def test_psi_detecta_deslocamento():
    rnd = random.Random(1)
    a = [rnd.betavariate(2, 5) for _ in range(5000)]
    b = [rnd.betavariate(5, 2) for _ in range(5000)]
    assert ev.psi(a, b, ev.SCORE_EDGES) > 0.25
    assert ev.psi([], b, ev.SCORE_EDGES) is None


def test_roc_auc():
    assert ev.roc_auc([0.1, 0.2, 0.8, 0.9], [0, 0, 1, 1]) == 1.0
    assert ev.roc_auc([0.9, 0.8, 0.2, 0.1], [0, 0, 1, 1]) == 0.0
    assert ev.roc_auc([0.5, 0.5], [0, 1]) == 0.5
    assert ev.roc_auc([0.5], [1]) is None


def test_gate_offline_do_modelo(model):
    result = ev.offline(model)
    assert result["passed"], result
    assert ev.offline(model, min_auc=1.01)["passed"] is False


def test_trafego_igual_a_referencia_fica_ok(baseline):
    report = ev.evaluate(_like_baseline(baseline), baseline, NOW - timedelta(hours=24), NOW)
    assert report.score_psi < ev.Thresholds().psi_warn
    assert all(v < ev.Thresholds().psi_warn for v in report.feature_psi.values())
    assert {c.name: c.status for c in report.checks}["score_psi"] == "OK"
    assert report.status == "OK"


def test_drift_de_valor_dispara_alerta(baseline, model):
    from pix.ai.features import Features

    # Todo mundo passa a pagar 20x mais que o histórico, à noite: o tráfego mudou.
    feats = [Features(f["amount"] * 20, True, f["amount_ratio"] * 20, f["recent_count"], f["new_payee"])
             for f in baseline.features[:400]]
    shifted = [_decision(score, f.as_dict()) for score, f in zip(model.score_many(feats), feats)]
    report = ev.evaluate(shifted, baseline, NOW - timedelta(hours=24), NOW)
    checks = {c.name: c.status for c in report.checks}
    assert checks["score_psi"] == "ALERT" and checks["feature_psi"] == "ALERT"
    assert report.status == "ALERT"


def test_precisao_baixa_nos_alertas_revisados(baseline):
    decisions = _like_baseline(baseline)
    decisions += [_decision(0.7, None, "OPEN_ALERT", "FALSE_POSITIVE", ["M_SCORE_REVIEW"], age_h=72)
                  for _ in range(22)]
    decisions += [_decision(0.9, None, "OPEN_ALERT", "CONFIRMED_FRAUD", ["R_HIGH_VALUE", "M_SCORE_HIGH"], age_h=72)
                  for _ in range(2)]
    report = ev.evaluate(decisions, baseline, NOW - timedelta(hours=24), NOW, label_start=NOW - timedelta(days=7))
    assert report.reviewed == 24 and report.confirmed_fraud == 2
    assert report.precision == pytest.approx(2 / 24, abs=1e-4)
    assert report.precision_model_only == 0.0  # os dois acertos tinham regra dura junto
    assert {c.name: c.status for c in report.checks}["alert_precision"] == "ALERT"
    # Os rótulos antigos não entram no drift da janela de 24 h
    assert report.decisions == len(_like_baseline(baseline))


def test_poucos_rotulos_nao_julgam_precisao(baseline):
    decisions = _like_baseline(baseline) + [_decision(0.7, None, "OPEN_ALERT", "FALSE_POSITIVE")]
    report = ev.evaluate(decisions, baseline, NOW - timedelta(hours=24), NOW)
    assert {c.name: c.status for c in report.checks}["alert_precision"] == "INSUFFICIENT_DATA"


def test_fila_de_revisao_antiga_avisa(baseline):
    pending = [{"id": 1, "created_at": NOW - timedelta(hours=30)}]
    report = ev.evaluate(_like_baseline(baseline), baseline, NOW - timedelta(hours=24), NOW, pending=pending)
    assert report.pending_review == 1 and report.oldest_pending_age_s == 30 * 3600
    assert {c.name: c.status for c in report.checks}["review_backlog"] == "WARN"
    assert report.status == "WARN"


def test_sem_dados_nao_e_ok(baseline):
    report = ev.evaluate([], baseline, NOW - timedelta(hours=24), NOW, pending=[])
    assert report.status == "INSUFFICIENT_DATA"


def test_run_com_repositorio_e_janela_anterior(client, repo, ctx, settings, model):
    for i in range(3):
        client.post("/pix", headers={"Idempotency-Key": f"e-{i}"}, json=pix_body())
    relay_once(repo, InProcessPublisher(ctx), settings.topic)
    report = ev.run(repo, model, baseline="synthetic")
    assert report.decisions == 3 and report.scored == 3
    prev = ev.run(repo, model, baseline="previous")
    assert prev.baseline == "previous:24h" and prev.score_psi is None  # janela anterior vazia
    with pytest.raises(ValueError):
        ev.run(repo, model, baseline="ontem")


def test_endpoint_de_avaliacao_publica_gauges(client, otel):
    r = client.get("/model/evaluation", params={"window_hours": 1})
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "INSUFFICIENT_DATA" and body["baseline"].startswith("synthetic:")
    assert otel.points("pix.model.health")[0].value == -1
    assert client.get("/model/evaluation", params={"baseline": "x"}).status_code == 422


def test_cli_offline_e_fail_on(capsys, monkeypatch):
    assert main(["evaluate-model", "--offline"]) == 0
    assert '"passed": true' in capsys.readouterr().out
    assert main(["evaluate-model", "--offline", "--min-auc", "1.01"]) == 1
    monkeypatch.setenv("PIX_BACKEND", "memory")
    assert main(["evaluate-model", "--json"]) == 0
    assert main(["evaluate-model", "--fail-on", "warn"]) == 0  # sem dados não é WARN
