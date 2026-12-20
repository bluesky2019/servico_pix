"""Engenharia de atributos para o score de risco."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal
from zoneinfo import ZoneInfo

from ..domain import PayerStats


@dataclass(frozen=True)
class Features:
    amount: float
    is_night: bool
    amount_ratio: float  # valor / média histórica do pagador (1.0 se histórico curto)
    recent_count: int  # pagamentos liquidados nos 10 min anteriores
    new_payee: bool

    def as_dict(self) -> dict:
        return {"amount": self.amount, "is_night": self.is_night, "amount_ratio": round(self.amount_ratio, 4),
                "recent_count": self.recent_count, "new_payee": self.new_payee}

    def vector(self) -> list[float]:
        import math

        return [
            math.log1p(self.amount),
            1.0 if self.is_night else 0.0,
            min(self.amount_ratio, 50.0),
            float(self.recent_count),
            1.0 if self.new_payee else 0.0,
        ]


def build_features(amount: Decimal, occurred_at: datetime, stats: PayerStats, tz: str,
                   night_start: int = 20, night_end: int = 6) -> Features:
    hour = occurred_at.astimezone(ZoneInfo(tz)).hour
    ratio = 1.0
    if stats.history_count >= 3 and stats.avg_amount > 0:
        ratio = float(amount / stats.avg_amount)
    return Features(
        amount=float(amount),
        is_night=hour >= night_start or hour < night_end,
        amount_ratio=ratio,
        recent_count=stats.recent_count,
        new_payee=not stats.payee_seen,
    )
