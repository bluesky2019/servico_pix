"""Avaliação contínua do modelo de risco.

Três perguntas, cada uma com um sinal diferente:

1. **Os dados mudaram?** (drift, não precisa de rótulo) PSI do score e de cada atributo de
   entrada, janela atual contra uma referência (a amostra sintética "normal" que treinou o
   modelo, ou uma janela anterior de produção).
2. **O modelo acerta?** (precisa de rótulo) Precisão dos alertas revisados por analistas:
   CONFIRMED_FRAUD / (CONFIRMED_FRAUD + FALSE_POSITIVE), no total e só dos alertas que o MODELO
   abriu (sem regra dura junto). Só alertas recebem rótulo, então não dá para medir recall aqui:
   fraudes que o modelo deixou passar só aparecem por outros canais (contestação, MED).
3. **A operação aguenta?** Taxa de alertas, fila de revisão e idade do alerta mais antigo.

E, fora de produção, um teste de regressão: AUC num conjunto rotulado sintético (`offline`),
que o CI roda a cada mudança no modelo.

Valores de corte (PSI 0,1 / 0,25) são a convenção usual de mercado; os demais são ilustrativos.
"""

from __future__ import annotations

import bisect
import math
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone

from . import synthetic
from .features import Features

SCORE_EDGES = [i / 10 for i in range(1, 10)]  # 10 faixas fixas em [0, 1]
# Faixas fixas por atributo (contínuos). Booleanos viram 2 faixas.
FEATURE_EDGES = {
    "log_amount": [3.0, 4.0, 4.5, 5.0, 5.5, 6.0, 7.0, 8.0, 9.5],
    "amount_ratio": [0.5, 0.75, 1.0, 1.25, 1.5, 2.0, 3.0, 5.0, 10.0],
    "recent_count": [0.5, 1.5, 2.5, 4.5],
    "is_night": [0.5],
    "new_payee": [0.5],
}
STATUS_ORDER = {"OK": 0, "WARN": 1, "ALERT": 2}
HEALTH_VALUE = {"OK": 0, "WARN": 1, "ALERT": 2, "INSUFFICIENT_DATA": -1}


@dataclass(frozen=True)
class Thresholds:
    psi_warn: float = 0.10
    psi_alert: float = 0.25
    min_decisions: int = 50  # abaixo disso, PSI é ruído
    min_labels: int = 20  # alertas revisados necessários para julgar a precisão
    precision_warn: float = 0.30
    precision_alert: float = 0.15
    alert_rate_max: float = 0.30  # mais que isso afoga os analistas
    backlog_max_age_h: float = 24.0


@dataclass
class Check:
    name: str
    status: str  # OK | WARN | ALERT | INSUFFICIENT_DATA
    value: float | None
    detail: str


@dataclass
class Report:
    window_start: str
    window_end: str
    label_window_start: str
    baseline: str
    decisions: int
    scored: int
    model_versions: dict[str, int]
    alert_rate: float | None
    alerts_by_priority: dict[str, int]
    reviewed: int
    confirmed_fraud: int
    false_positive: int
    precision: float | None
    precision_model_only: float | None
    pending_review: int
    oldest_pending_age_s: float | None
    score_psi: float | None
    feature_psi: dict[str, float]
    checks: list[Check] = field(default_factory=list)
    status: str = "OK"

    def to_dict(self) -> dict:
        return asdict(self)


# ---- estatística ------------------------------------------------------------
def histogram(values: list[float], edges: list[float]) -> list[float]:
    """Proporção de valores em cada faixa definida por `edges` (len(edges) + 1 faixas)."""
    counts = [0] * (len(edges) + 1)
    for v in values:
        counts[bisect.bisect_right(edges, v)] += 1
    n = len(values) or 1
    return [c / n for c in counts]


def psi(reference: list[float], current: list[float], edges: list[float], eps: float = 1e-4) -> float | None:
    """Population Stability Index. < 0,1 estável; 0,1 a 0,25 atenção; > 0,25 mudança relevante."""
    if not reference or not current:
        return None
    r, c = histogram(reference, edges), histogram(current, edges)
    total = 0.0
    for pr, pc in zip(r, c):
        pr, pc = max(pr, eps), max(pc, eps)  # faixa vazia não vira log(0)
        total += (pc - pr) * math.log(pc / pr)
    return round(total, 4)


def roc_auc(scores: list[float], labels: list[int]) -> float | None:
    """AUC pela estatística de Mann-Whitney (empates valem 1/2). Sem scikit-learn."""
    pos = [s for s, y in zip(scores, labels) if y]
    neg = sorted(s for s, y in zip(scores, labels) if not y)
    if not pos or not neg:
        return None
    wins = 0.0
    for p in pos:
        lo, hi = bisect.bisect_left(neg, p), bisect.bisect_right(neg, p)
        wins += lo + (hi - lo) / 2
    return wins / (len(pos) * len(neg))


def feature_columns(feats: list[dict]) -> dict[str, list[float]]:
    cols: dict[str, list[float]] = {k: [] for k in FEATURE_EDGES}
    for f in feats:
        cols["log_amount"].append(math.log1p(float(f["amount"])))
        cols["amount_ratio"].append(min(float(f["amount_ratio"]), 50.0))
        cols["recent_count"].append(float(f["recent_count"]))
        cols["is_night"].append(1.0 if f["is_night"] else 0.0)
        cols["new_payee"].append(1.0 if f["new_payee"] else 0.0)
    return cols


# ---- referência ---------------------------------------------------------------
@dataclass
class Baseline:
    name: str
    scores: list[float]
    features: list[dict]


def synthetic_baseline(model, n: int = 2000, seed: int = 1001) -> Baseline:
    """A distribuição para a qual o modelo foi treinado (outra semente, mesmo gerador)."""
    feats: list[Features] = synthetic.normal(seed, n)
    return Baseline(f"synthetic:{model.version}", model.score_many(feats), [f.as_dict() for f in feats])


_SYNTHETIC_CACHE: dict[str, Baseline] = {}  # a referência sintética só muda com o modelo


def decisions_baseline(name: str, decisions: list[dict]) -> Baseline:
    return Baseline(name, [d["risk_score"] for d in decisions if d.get("risk_score") is not None],
                    [d["features"] for d in decisions if d.get("features")])


# ---- avaliação ----------------------------------------------------------------
def _overall(checks: list[Check]) -> str:
    """Pior status entre os checks; sem problema achado e sem dados para o drift do score,
    o resultado é INSUFFICIENT_DATA (e não um OK enganoso)."""
    worst = max((c.status for c in checks if c.status in STATUS_ORDER), key=STATUS_ORDER.__getitem__,
                default="OK")
    if worst == "OK" and any(c.name == "score_psi" and c.status == "INSUFFICIENT_DATA" for c in checks):
        return "INSUFFICIENT_DATA"
    return worst


def _psi_status(value: float | None, enough: bool, t: Thresholds) -> str:
    if value is None or not enough:
        return "INSUFFICIENT_DATA"
    return "ALERT" if value >= t.psi_alert else "WARN" if value >= t.psi_warn else "OK"


def _precision(alerts: list[dict]) -> tuple[float | None, int, int]:
    tp = sum(1 for d in alerts if d["review_status"] == "CONFIRMED_FRAUD")
    fp = sum(1 for d in alerts if d["review_status"] == "FALSE_POSITIVE")
    return (round(tp / (tp + fp), 4) if tp + fp else None), tp, fp


def evaluate(decisions: list[dict], baseline: Baseline, window_start: datetime, window_end: datetime,
             label_start: datetime | None = None, pending: list[dict] | None = None,
             t: Thresholds = Thresholds()) -> Report:
    """Avalia as decisões.

    Drift e taxa de alertas usam a janela [window_start, window_end]. A precisão usa a janela de
    rótulos, que começa em `label_start` (mais longa: a revisão humana chega com atraso).
    `decisions` deve cobrir as duas. `pending` são os alertas ainda abertos, de qualquer data.
    """
    label_start = label_start or window_start
    labeled = [d for d in decisions if label_start <= d["created_at"] <= window_end]
    decisions = [d for d in decisions if window_start <= d["created_at"] <= window_end]
    scored = [d for d in decisions if d.get("risk_score") is not None]
    alerts = [d for d in decisions if d["action"] == "OPEN_ALERT"]
    labeled_alerts = [d for d in labeled if d["action"] == "OPEN_ALERT"]
    # Alertas que só o modelo abriu: nenhum motivo de regra dura (R_*) junto.
    model_alerts = [d for d in labeled_alerts if not any(r.startswith("R_") for r in d.get("reasons", []))]
    precision, tp, fp = _precision(labeled_alerts)
    precision_model, _, _ = _precision(model_alerts)

    versions: dict[str, int] = {}
    by_priority: dict[str, int] = {}
    for d in decisions:
        versions[d["model_version"]] = versions.get(d["model_version"], 0) + 1
    for d in alerts:
        by_priority[d["priority"]] = by_priority.get(d["priority"], 0) + 1

    pending = pending if pending is not None else [d for d in decisions if d["review_status"] == "PENDING_REVIEW"]
    oldest = min((d["created_at"] for d in pending), default=None)
    oldest_age = round((window_end - oldest).total_seconds(), 1) if oldest else None

    score_psi = psi(baseline.scores, [d["risk_score"] for d in scored], SCORE_EDGES)
    cur_feats = [d["features"] for d in decisions if d.get("features")]
    feature_psi: dict[str, float] = {}
    if cur_feats and baseline.features:
        ref_cols, cur_cols = feature_columns(baseline.features), feature_columns(cur_feats)
        for name, edges in FEATURE_EDGES.items():
            value = psi(ref_cols[name], cur_cols[name], edges)
            if value is not None:
                feature_psi[name] = value

    enough = len(scored) >= t.min_decisions
    checks = [Check("score_psi", _psi_status(score_psi, enough, t), score_psi,
                    f"PSI do score contra {baseline.name} ({len(scored)} decisões pontuadas)")]
    if feature_psi:
        name, value = max(feature_psi.items(), key=lambda kv: kv[1])
        checks.append(Check("feature_psi", _psi_status(value, len(cur_feats) >= t.min_decisions, t), value,
                            f"maior PSI entre os atributos: {name}"))

    labels = tp + fp
    if labels < t.min_labels:
        checks.append(Check("alert_precision", "INSUFFICIENT_DATA", precision,
                            f"{labels} alertas revisados (mínimo {t.min_labels})"))
    else:
        st = "ALERT" if precision < t.precision_alert else "WARN" if precision < t.precision_warn else "OK"
        checks.append(Check("alert_precision", st, precision, f"{tp} fraudes confirmadas em {labels} revisões"))

    alert_rate = round(len(alerts) / len(decisions), 4) if decisions else None
    if alert_rate is None or len(decisions) < t.min_decisions:
        checks.append(Check("alert_rate", "INSUFFICIENT_DATA", alert_rate, f"{len(decisions)} decisões na janela"))
    else:
        checks.append(Check("alert_rate", "WARN" if alert_rate > t.alert_rate_max else "OK", alert_rate,
                            f"{len(alerts)} alertas em {len(decisions)} decisões (máximo {t.alert_rate_max:.0%})"))

    age_h = (oldest_age or 0) / 3600
    checks.append(Check("review_backlog", "WARN" if age_h > t.backlog_max_age_h else "OK", oldest_age,
                        f"{len(pending)} alertas aguardando revisão"))

    return Report(
        window_start=window_start.isoformat(), window_end=window_end.isoformat(),
        label_window_start=label_start.isoformat(), baseline=baseline.name,
        decisions=len(decisions), scored=len(scored), model_versions=versions, alert_rate=alert_rate,
        alerts_by_priority=by_priority, reviewed=labels, confirmed_fraud=tp, false_positive=fp,
        precision=precision, precision_model_only=precision_model, pending_review=len(pending),
        oldest_pending_age_s=oldest_age, score_psi=score_psi, feature_psi=feature_psi, checks=checks,
        status=_overall(checks),
    )


def offline(model, min_auc: float = 0.85) -> dict:
    """Teste de regressão do modelo no conjunto rotulado sintético (roda no CI)."""
    feats, labels = synthetic.golden_set()
    auc = roc_auc(model.score_many(feats), labels)
    return {"model_version": model.version, "golden_set": len(labels), "frauds": sum(labels),
            "auc": round(auc, 4) if auc is not None else None, "min_auc": min_auc,
            "passed": auc is not None and auc >= min_auc}


def publish_metrics(report: Report) -> None:
    """Coloca o resultado nos gauges `pix.model.*` (exportados no próximo ciclo do OTel)."""
    from .. import telemetry as tel

    def put(name: str, value: float | None, attrs: dict | None = None) -> None:
        tel.gauges.set(name, [] if value is None else [(value, attrs or {})])

    put("pix.model.score_psi", report.score_psi, {"baseline": report.baseline.split(":")[0]})
    tel.gauges.set("pix.model.feature_psi", [(v, {"feature": k}) for k, v in report.feature_psi.items()])
    put("pix.model.alert_rate", report.alert_rate)
    put("pix.model.alert_precision", report.precision)
    put("pix.model.labels", report.reviewed)
    put("pix.model.review_backlog", report.pending_review)
    put("pix.model.oldest_pending_age", report.oldest_pending_age_s)
    put("pix.model.health", HEALTH_VALUE[report.status])


def now_utc() -> datetime:
    return datetime.now(timezone.utc)


def run(repo, model, window_hours: float = 24, label_days: float = 7, baseline: str = "synthetic",
        t: Thresholds = Thresholds(), now: datetime | None = None) -> Report:
    """Lê as decisões do repositório e avalia. `baseline`: "synthetic" ou "previous" (janela
    anterior de mesmo tamanho, útil para pegar mudança brusca depois que o tráfego real já
    se afastou do sintético)."""
    from datetime import timedelta

    if baseline not in {"synthetic", "previous"}:
        raise ValueError(f"baseline inválida: {baseline!r} (use 'synthetic' ou 'previous')")
    end = now or now_utc()
    start = end - timedelta(hours=window_hours)
    label_start = min(start, end - timedelta(days=label_days))
    fetch_from = min(label_start, start - timedelta(hours=window_hours))
    decisions = repo.decisions_since(fetch_from)
    if baseline == "previous":
        prev = [d for d in decisions if start - timedelta(hours=window_hours) <= d["created_at"] < start]
        ref = decisions_baseline(f"previous:{window_hours:g}h", prev)
    else:
        ref = _SYNTHETIC_CACHE.get(model.version) or _SYNTHETIC_CACHE.setdefault(model.version,
                                                                                 synthetic_baseline(model))
    return evaluate(decisions, ref, start, end, label_start, repo.pending_alerts(), t)
