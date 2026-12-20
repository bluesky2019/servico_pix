"""Ramo 2: consumidores do Kafka. Todos idempotentes por (consumidor, event_id)."""

from __future__ import annotations

import time
from dataclasses import dataclass
from datetime import datetime, timedelta
from decimal import Decimal
from typing import Callable

from .ai.features import build_features
from .ai.model import RiskModel
from .ai.policy import POLICY_VERSION, decide
from .ai.summary import Summarizer
from .config import Settings
from .domain import EVT_SETTLED, AiDecision, money
from .events import EventCodec, build_codec


@dataclass
class Context:
    repo: object
    settings: Settings
    model: RiskModel | None = None
    summarizer: Summarizer | None = None
    codec: EventCodec | None = None  # lê Avro e JSON; por padrão, o mesmo do repositório

    def __post_init__(self) -> None:
        if self.codec is None:
            self.codec = getattr(self.repo, "codec", None) or build_codec(self.settings)
        if self.model is None:
            self.model = RiskModel()
        if self.summarizer is None:
            self.summarizer = Summarizer(self.settings)


def handle_ledger(ctx: Context, ev: dict) -> None:
    if ev["type"] != EVT_SETTLED:
        return
    d = ev["data"]
    ctx.repo.record_ledger(ev["event_id"], d["end_to_end_id"], d["payer_account_id"],
                           d["payee_account_id"], Decimal(d["amount"]))


def handle_notifications(ctx: Context, ev: dict) -> None:
    d = ev["data"]
    amount = f"R$ {money(d['amount'])}".replace(".", ",")
    if ev["type"] == EVT_SETTLED:
        items = [(d["payer_account_id"], f"Pix de {amount} enviado."),
                 (d["payee_account_id"], f"Você recebeu um Pix de {amount}.")]
    else:
        items = [(d["payer_account_id"], f"Pix de {amount} não realizado ({d['reason']}).")]
    ctx.repo.record_notifications(ev["event_id"], d["end_to_end_id"], items)


def handle_aml(ctx: Context, ev: dict) -> None:
    """PLD (simulação): regra determinística simples por valor. Parâmetro ilustrativo."""
    if ev["type"] != EVT_SETTLED:
        return
    d = ev["data"]
    if Decimal(d["amount"]) >= ctx.settings.aml_threshold:
        ctx.repo.save_aml_flag(ev["event_id"], d["end_to_end_id"], "AML_HIGH_VALUE",
                               f"Valor {d['amount']} >= {ctx.settings.aml_threshold}")


def handle_fraud(ctx: Context, ev: dict) -> None:
    """Ramo de IA: pontua, a política determinística decide, o resultado vira auditoria."""
    if ev["type"] != EVT_SETTLED:
        return
    s, d = ctx.settings, ev["data"]
    occurred = datetime.fromisoformat(ev["occurred_at"])
    amount = Decimal(d["amount"])
    stats = ctx.repo.payer_stats(d["payer_account_id"], d["payee_account_id"], d["end_to_end_id"],
                                 occurred - timedelta(minutes=10), occurred)
    feats = build_features(amount, occurred, stats, s.timezone, s.night_start_hour, s.night_end_hour)
    risk = ctx.model.score(feats) if s.ai_enabled else None  # kill switch
    result = decide(s, feats, amount, risk)

    summary, source, prompt_hash = "", "none", None
    if result.action == "OPEN_ALERT":
        summary, source, prompt_hash = ctx.summarizer.summarize(feats, risk, result.reasons)

    ctx.repo.save_decision(ev["event_id"], AiDecision(
        end_to_end_id=d["end_to_end_id"],
        risk_score=round(risk, 4) if risk is not None else None,
        model_version=ctx.model.version if s.ai_enabled else "disabled",
        policy_version=POLICY_VERSION,
        priority=result.priority,
        action=result.action,
        reasons=result.reasons,
        summary=summary,
        summary_source=source,
        prompt_sha256=prompt_hash,
    ))


HANDLERS: dict[str, Callable[[Context, dict], None]] = {
    "ledger": handle_ledger,
    "notifications": handle_notifications,
    "aml": handle_aml,
    "fraud": handle_fraud,
}


def process_with_retry(fn: Callable[[], None], attempts: int = 3, backoff: float = 0.2) -> Exception | None:
    """Tenta algumas vezes; devolve a última exceção (o chamador manda para a DLT)."""
    last: Exception | None = None
    for i in range(attempts):
        try:
            fn()
            return None
        except Exception as exc:  # noqa: BLE001 - qualquer erro vai para retry/DLT
            last = exc
            time.sleep(backoff * (2 ** i))
    return last
