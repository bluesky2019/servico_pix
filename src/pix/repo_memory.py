"""Repositório em memória: testes e `pix demo` (sem Docker). Mesma semântica do Oracle."""

from __future__ import annotations

import json
import threading
from datetime import datetime, timedelta, timezone
from decimal import Decimal

from .domain import (
    ACSC,
    RJCT,
    AiDecision,
    OutboxRow,
    Payment,
    PaymentDraft,
    PayerStats,
    money,
    payment_event,
)
from .errors import IdempotencyConflict


class MemoryRepo:
    def __init__(self) -> None:
        self._lock = threading.RLock()
        self.accounts: dict[int, dict] = {}
        self.keys: dict[str, int] = {}
        self.payments: dict[str, Payment] = {}
        self._idem: dict[tuple[int, str], tuple[str, str]] = {}
        self.outbox: list[dict] = []
        self._seq = 0
        self._processed: set[tuple[str, str]] = set()
        self.ledger: list[dict] = []
        self.notifications: list[dict] = []
        self.aml_flags: list[dict] = []
        self.decisions: list[dict] = []

    # ---- seed / leitura -------------------------------------------------
    def seed_demo(self) -> None:
        with self._lock:
            for acc_id, holder, bal in DEMO_ACCOUNTS:
                self.accounts.setdefault(acc_id, {"holder": holder, "balance": money(bal)})
            for key, acc_id in DEMO_KEYS:
                self.keys.setdefault(key, acc_id)

    def get_key_account(self, key: str) -> int | None:
        return self.keys.get(key)

    def get_payment(self, e2e: str) -> Payment | None:
        return self.payments.get(e2e)

    def balance(self, account_id: int) -> Decimal:
        return self.accounts[account_id]["balance"]

    # ---- ramo síncrono: transação única ---------------------------------
    def execute_payment(self, d: PaymentDraft) -> Payment:
        with self._lock:
            idem = (d.payer_account_id, d.idempotency_key)
            if idem in self._idem:
                e2e, h = self._idem[idem]
                if h != d.body_hash:
                    raise IdempotencyConflict()
                p = self.payments[e2e]
                return Payment(**{**p.__dict__, "replayed": True})

            status, reason = ACSC, None
            payer = self.accounts.get(d.payer_account_id)
            payee = self.accounts.get(d.payee_account_id)
            if d.pre_reject_reason:
                status, reason = RJCT, d.pre_reject_reason
            elif payer is None:
                status, reason = RJCT, "PAYER_NOT_FOUND"
            elif payee is None:
                status, reason = RJCT, "PAYEE_NOT_FOUND"
            elif payer["balance"] < d.amount:
                status, reason = RJCT, "INSUFFICIENT_FUNDS"
            else:
                payer["balance"] -= d.amount
                payee["balance"] += d.amount

            payment = Payment(d.end_to_end_id, status, reason, d.payer_account_id,
                              d.payee_account_id, d.payee_key, money(d.amount), d.created_at)
            self.payments[d.end_to_end_id] = payment
            self._idem[idem] = (d.end_to_end_id, d.body_hash)

            etype, envelope = payment_event(d, status, reason)
            self._seq += 1
            self.outbox.append({"seq": self._seq, "event_id": envelope["event_id"], "event_type": etype,
                                "key": str(d.payer_account_id), "payload": json.dumps(envelope),
                                "traceparent": d.traceparent, "published": False, "created_at": datetime.now(timezone.utc)})
            return payment

    # ---- outbox ----------------------------------------------------------
    def fetch_unpublished(self, limit: int) -> list[OutboxRow]:
        with self._lock:
            rows = [r for r in self.outbox if not r["published"]][:limit]
            return [OutboxRow(r["seq"], r["event_id"], r["event_type"], r["key"], r["payload"], r.get("traceparent"))
                    for r in rows]

    def mark_published(self, seqs: list[int]) -> None:
        with self._lock:
            for r in self.outbox:
                if r["seq"] in seqs:
                    r["published"] = True

    def purge_outbox(self, retention_days: int, only_published: bool) -> int:
        """Mesma regra do Oracle, por dia: apaga os dias que terminaram há mais de `retention_days`
        dias. No modo polling, um dia com evento não publicado fica inteiro. Devolve quantos dias saíram."""
        limit = datetime.now(timezone.utc).date() - timedelta(days=retention_days)
        with self._lock:
            days: dict = {}
            for r in self.outbox:
                days.setdefault(r["created_at"].date(), []).append(r)
            drop = {day for day, rows in days.items()
                    if day < limit and not (only_published and any(not r["published"] for r in rows))}
            self.outbox = [r for r in self.outbox if r["created_at"].date() not in drop]
            return len(drop)

    def pending_outbox(self) -> int:
        with self._lock:
            return sum(1 for r in self.outbox if not r["published"])

    # ---- consumidores idempotentes --------------------------------------
    def _once(self, consumer: str, event_id: str) -> bool:
        k = (consumer, event_id)
        if k in self._processed:
            return False
        self._processed.add(k)
        return True

    def record_ledger(self, event_id, e2e, payer, payee, amount: Decimal) -> bool:
        with self._lock:
            if not self._once("ledger", event_id):
                return False
            self.ledger.append({"e2e": e2e, "account": payer, "direction": "DEBIT", "amount": amount})
            self.ledger.append({"e2e": e2e, "account": payee, "direction": "CREDIT", "amount": amount})
            return True

    def record_notifications(self, event_id, e2e, items: list[tuple[int, str]]) -> bool:
        with self._lock:
            if not self._once("notifications", event_id):
                return False
            for acc, msg in items:
                self.notifications.append({"e2e": e2e, "account": acc, "message": msg})
            return True

    def save_aml_flag(self, event_id, e2e, rule_code, detail) -> bool:
        with self._lock:
            if not self._once("aml", event_id):
                return False
            self.aml_flags.append({"e2e": e2e, "rule": rule_code, "detail": detail})
            return True

    def save_decision(self, event_id: str, dec: AiDecision) -> bool:
        with self._lock:
            if not self._once("fraud", event_id):
                return False
            self.decisions.append({
                "id": len(self.decisions) + 1, "event_id": event_id, "end_to_end_id": dec.end_to_end_id,
                "risk_score": dec.risk_score, "priority": dec.priority, "action": dec.action,
                "reasons": list(dec.reasons), "summary": dec.summary, "summary_source": dec.summary_source,
                "review_status": "PENDING_REVIEW" if dec.action == "OPEN_ALERT" else "NOT_REQUIRED",
                "model_version": dec.model_version, "policy_version": dec.policy_version,
                "prompt_sha256": dec.prompt_sha256,
                "features": dict(dec.features) if dec.features else None,
                "created_at": datetime.now(timezone.utc).isoformat(),
            })
            return True

    def payer_stats(self, payer_id: int, payee_id: int, exclude_e2e: str, since: datetime,
                    before: datetime) -> PayerStats:
        with self._lock:
            hist = [p for p in self.payments.values()
                    if p.payer_account_id == payer_id and p.status == ACSC and p.end_to_end_id != exclude_e2e
                    and p.created_at < before]
            avg = sum((p.amount for p in hist), Decimal("0")) / len(hist) if hist else Decimal("0")
            return PayerStats(
                avg_amount=money(avg),
                history_count=len(hist),
                recent_count=sum(1 for p in hist if p.created_at >= since),
                payee_seen=any(p.payee_account_id == payee_id for p in hist),
            )

    def resolve_alert(self, alert_id: int, decision: str, analyst: str) -> bool:
        with self._lock:
            for d in self.decisions:
                if d["id"] == alert_id and d["review_status"] == "PENDING_REVIEW":
                    d["review_status"] = decision
                    d["reviewed_by"] = analyst
                    return True
            return False

    # ---- consultas para a API/dashboard ---------------------------------
    def list_payments(self, limit: int = 50) -> list[dict]:
        with self._lock:
            items = sorted(self.payments.values(), key=lambda p: p.created_at, reverse=True)[:limit]
            return [{"end_to_end_id": p.end_to_end_id, "status": p.status, "reason": p.reason,
                     "payer_account_id": p.payer_account_id, "payee_key": p.payee_key,
                     "amount": format(p.amount, "f"), "created_at": p.created_at.isoformat()} for p in items]

    def list_decisions(self, limit: int = 50, only_alerts: bool = False) -> list[dict]:
        with self._lock:
            rows = [d for d in self.decisions if d["action"] == "OPEN_ALERT" or not only_alerts]
            return list(reversed(rows))[:limit]

    def decisions_since(self, since: datetime) -> list[dict]:
        """Decisões criadas a partir de `since` (UTC), para a avaliação contínua do modelo."""
        with self._lock:
            out = []
            for d in self.decisions:
                created = datetime.fromisoformat(d["created_at"])
                if created >= since:
                    out.append({k: d[k] for k in ("risk_score", "priority", "action", "reasons", "review_status",
                                                  "model_version", "features")} | {"created_at": created})
            return out

    def pending_alerts(self) -> list[dict]:
        """Alertas ainda sem revisão (qualquer data): tamanho e idade da fila."""
        with self._lock:
            return [{"id": d["id"], "created_at": datetime.fromisoformat(d["created_at"])}
                    for d in self.decisions if d["review_status"] == "PENDING_REVIEW"]

    def stats(self) -> dict:
        with self._lock:
            return {
                "payments_settled": sum(1 for p in self.payments.values() if p.status == ACSC),
                "payments_rejected": sum(1 for p in self.payments.values() if p.status == RJCT),
                "outbox_pending": self.pending_outbox(),
                "ledger_entries": len(self.ledger),
                "notifications": len(self.notifications),
                "aml_flags": len(self.aml_flags),
                "ai_decisions": len(self.decisions),
                "alerts_pending": sum(1 for d in self.decisions if d["review_status"] == "PENDING_REVIEW"),
            }

    def close(self) -> None:
        pass


DEMO_ACCOUNTS = [
    (1, "Ana Souza", "200000.00"),
    (2, "Bruno Lima", "30000.00"),
    (3, "Carla Dias", "5000.00"),
    (4, "Diego Rocha", "800.00"),
    (5, "Empresa Exemplo Ltda", "500000.00"),
]
DEMO_KEYS = [
    ("ana@exemplo.com", 1),
    ("bruno@exemplo.com", 2),
    ("carla@exemplo.com", 3),
    ("diego@exemplo.com", 4),
    ("11222333000144", 5),
]

