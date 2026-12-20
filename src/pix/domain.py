"""Modelos de domínio, eventos e funções puras (sem I/O)."""

from __future__ import annotations

import hashlib
import json
import secrets
import string
import uuid
from dataclasses import dataclass, field
from datetime import datetime
from decimal import Decimal

from pydantic import BaseModel, Field

ACSC = "ACSC"  # liquidado (nomenclatura ISO 20022 usada no Pix)
RJCT = "RJCT"  # rejeitado
PENDING = "PENDING"

EVT_SETTLED = "pix.payment.settled"
EVT_REJECTED = "pix.payment.rejected"

_ALNUM = string.ascii_letters + string.digits


class ApiProblem(Exception):
    """Erro de negócio mapeado para application/problem+json (RFC 9457)."""

    def __init__(self, status: int, title: str, detail: str = "") -> None:
        super().__init__(title)
        self.status, self.title, self.detail = status, title, detail


class PixRequest(BaseModel):
    payer_account_id: int = Field(gt=0)
    payee_key: str = Field(min_length=3, max_length=77)
    amount: Decimal = Field(gt=0, max_digits=15, decimal_places=2)
    description: str = Field(default="", max_length=140)


@dataclass(frozen=True)
class PaymentDraft:
    end_to_end_id: str
    idempotency_key: str
    body_hash: str
    payer_account_id: int
    payee_account_id: int
    payee_key: str
    amount: Decimal
    description: str
    correlation_id: str
    created_at: datetime  # UTC
    pre_reject_reason: str | None = None
    traceparent: str | None = None  # W3C trace context; vai para o outbox e daí para o cabeçalho Kafka


@dataclass
class Payment:
    end_to_end_id: str
    status: str
    reason: str | None
    payer_account_id: int
    payee_account_id: int
    payee_key: str
    amount: Decimal
    created_at: datetime
    replayed: bool = False


@dataclass(frozen=True)
class PayerStats:
    avg_amount: Decimal
    history_count: int
    recent_count: int  # liquidados nos últimos 10 min (sem contar o atual)
    payee_seen: bool


@dataclass
class OutboxRow:
    seq: int
    event_id: str
    event_type: str
    key: str
    payload: str
    traceparent: str | None = None


@dataclass
class AiDecision:
    end_to_end_id: str
    risk_score: float | None
    model_version: str
    policy_version: str
    priority: str  # NONE | MEDIUM | HIGH
    action: str  # NONE | OPEN_ALERT (a IA nunca bloqueia nada)
    reasons: list[str] = field(default_factory=list)
    summary: str = ""
    summary_source: str = "none"  # none | template | llm
    prompt_sha256: str | None = None
    review_status: str = "NOT_REQUIRED"
    features: dict | None = None  # entrada do modelo, para auditoria e monitoramento de drift


def money(value: Decimal | str | float) -> Decimal:
    return Decimal(str(value)).quantize(Decimal("0.01"))


def compute_body_hash(payer: int, key: str, amount: Decimal, description: str) -> str:
    canonical = json.dumps(
        {"payer": payer, "key": key, "amount": format(money(amount), "f"), "description": description},
        sort_keys=True,
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def new_e2e(ispb: str, now_utc: datetime) -> str:
    """Formato ilustrativo: 'E' + ISPB(8) + AAAAMMDDHHMM + 11 alfanuméricos = 32."""
    tail = "".join(secrets.choice(_ALNUM) for _ in range(11))
    return f"E{ispb}{now_utc.strftime('%Y%m%d%H%M')}{tail}"


def payment_event(d: PaymentDraft, status: str, reason: str | None) -> tuple[str, dict]:
    """Monta o envelope do evento. A descrição livre NÃO vai no evento (privacidade
    e proteção contra injeção de texto em consumidores de IA)."""
    etype = EVT_SETTLED if status == ACSC else EVT_REJECTED
    return etype, {
        "event_id": str(uuid.uuid4()),
        "type": etype,
        "version": 1,
        "occurred_at": d.created_at.isoformat(),
        "correlation_id": d.correlation_id,
        "data": {
            "end_to_end_id": d.end_to_end_id,
            "status": status,
            "reason": reason,
            "payer_account_id": d.payer_account_id,
            "payee_account_id": d.payee_account_id,
            "payee_key": d.payee_key,
            "amount": format(money(d.amount), "f"),
        },
    }
