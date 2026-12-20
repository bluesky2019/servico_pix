"""Ramo 1: chamada direta (síncrona). O cliente espera a resposta."""

from __future__ import annotations

import time
from datetime import datetime, timezone
from typing import Callable
from zoneinfo import ZoneInfo

from . import telemetry as tel
from .config import Settings
from .errors import IdempotencyConflict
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
        """Span `pix.pay` + métricas em volta da regra de negócio (que fica em `_pay`)."""
        started = time.perf_counter()
        with tel.tracer.start_as_current_span("pix.pay", attributes={"pix.correlation_id": correlation_id}) as span:
            try:
                payment = self._pay(req, idempotency_key, correlation_id)
            except ApiProblem as exc:
                span.set_attribute("http.response.status_code", exc.status)
                tel.payments.add(1, {"status": "ERROR", "reason": exc.title, "replayed": False,
                                     "error_type": "client" if exc.status < 500 else "internal"})
                raise
            except IdempotencyConflict:
                span.set_attribute("http.response.status_code", 422)
                tel.payments.add(1, {"status": "ERROR", "reason": "IDEMPOTENCY_CONFLICT", "replayed": False,
                                     "error_type": "client"})
                raise
            except Exception as exc:
                tel.mark_error(span, exc)
                tel.payments.add(1, {"status": "ERROR", "reason": type(exc).__name__, "replayed": False,
                                     "error_type": "internal"})
                raise
            finally:
                tel.payment_duration.record(time.perf_counter() - started)
            span.set_attributes({"pix.end_to_end_id": payment.end_to_end_id, "pix.status": payment.status,
                                 "pix.replayed": payment.replayed})
            tel.payments.add(1, {"status": payment.status, "reason": payment.reason or "",
                                 "replayed": payment.replayed})
            return payment

    def _pay(self, req: PixRequest, idempotency_key: str | None, correlation_id: str) -> Payment:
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
            traceparent=tel.current_traceparent(),
        )
        return self.repo.execute_payment(draft)  # transação única: saldo + pagamento + outbox
