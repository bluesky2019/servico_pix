"""Política DETERMINÍSTICA: a fronteira entre o que a IA propõe e o que o banco faz.

- Regras duras valem mesmo com o modelo desligado (kill switch).
- O score só pode ELEVAR a prioridade para revisão humana. Não existe ação de bloqueio aqui:
  o máximo que o sistema faz sozinho é abrir um alerta para um analista.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal

from ..config import Settings
from .features import Features

POLICY_VERSION = "policy-2026.12-1"
ORDER = {"NONE": 0, "MEDIUM": 1, "HIGH": 2}


@dataclass(frozen=True)
class PolicyResult:
    priority: str
    action: str  # NONE | OPEN_ALERT
    reasons: list[str]


def decide(settings: Settings, f: Features, amount: Decimal, risk: float | None) -> PolicyResult:
    priority, reasons = "NONE", []

    def raise_to(level: str, reason: str) -> None:
        nonlocal priority
        reasons.append(reason)
        if ORDER[level] > ORDER[priority]:
            priority = level

    # Regras duras (auditáveis, independentes do modelo)
    if amount >= settings.high_value:
        raise_to("HIGH", "R_HIGH_VALUE")
    if f.recent_count >= settings.velocity_limit:
        raise_to("HIGH", "R_VELOCITY")

    # Proposta do modelo (só se o kill switch permitir)
    if risk is None:
        reasons.append("AI_DISABLED")
    elif risk >= settings.high_threshold:
        raise_to("HIGH", "M_SCORE_HIGH")
    elif risk >= settings.review_threshold:
        raise_to("MEDIUM", "M_SCORE_REVIEW")

    return PolicyResult(priority, "OPEN_ALERT" if priority != "NONE" else "NONE", reasons)
