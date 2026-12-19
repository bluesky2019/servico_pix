"""Ramo 1: chamada direta (síncrona). O cliente espera a resposta."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Callable
from zoneinfo import ZoneInfo

from .config import Settings
from .domain import (
    ApiProblem,
    Payment,
    PaymentDraft,
    PixRequest,
    compute_body_hash,
    new_e2e,
)


class PixService:
    def __init__(
        self,
        repo,
        settings: Settings,
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
    ) -> None:
        self.repo, self.settings, self.clock = repo, settings, clock

    def _is_night(self, now_utc: datetime) -> bool:
        hour = now_utc.astimezone(ZoneInfo(self.settings.timezone)).hour
        s = self.settings
        return hour >= s.night_start_hour or hour < s.night_end_hour

    def pay(self, req: PixRequest, idempotency_key: str | None, correlation_id: str) -> Payment:
        if not idempotency_key or not idempotency_key.strip():
            raise ApiProblem(400, "Cabeçalho Idempotency-Key obrigatório",
                             "Envie um UUID único por tentativa de pagamento.")
        if len(idempotency_key) > 128:
            raise ApiProblem(400, "Idempotency-Key inválido", "Máximo de 128 caracteres.")

        payee_account = self.repo.get_key_account(req.payee_key)
        if payee_account is None:
            raise ApiProblem(404, "Chave Pix não encontrada", "A chave informada não existe no diretório.")
        if payee_account == req.payer_account_id:
            raise ApiProblem(422, "Pagador e recebedor iguais", "Não é possível enviar Pix para a própria conta.")

        now = self.clock()
        pre_reject = None
        if self._is_night(now) and req.amount > self.settings.night_limit:
            pre_reject = "NIGHT_LIMIT_EXCEEDED"

        draft = PaymentDraft(
            end_to_end_id=new_e2e(self.settings.ispb, now),
            idempotency_key=idempotency_key.strip(),
            body_hash=compute_body_hash(req.payer_account_id, req.payee_key, req.amount, req.description),
            payer_account_id=req.payer_account_id,
            payee_account_id=payee_account,
            payee_key=req.payee_key,
            amount=req.amount,
            description=req.description,
            correlation_id=correlation_id,
            created_at=now,
            pre_reject_reason=pre_reject,
        )
        return self.repo.execute_payment(draft)  # transação única: saldo + pagamento + outbox
