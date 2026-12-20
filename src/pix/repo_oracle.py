"""Repositório Oracle (python-oracledb em modo thin: não precisa de Oracle Client)."""

from __future__ import annotations

import json
import re
from datetime import datetime, timezone
from decimal import Decimal
from importlib import resources

import oracledb

from .config import Settings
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
from .repo_memory import DEMO_ACCOUNTS, DEMO_KEYS

# NUMBER -> Decimal (dinheiro nunca em float) e CLOB -> str.
oracledb.defaults.fetch_decimals = True
oracledb.defaults.fetch_lobs = False

_UNIQUE_VIOLATION = 1  # ORA-00001
_NAME_IN_USE = 955  # ORA-00955
_SUPPLEMENTAL_LOG_EXISTS = 32588  # ORA-32588 (log suplementar da tabela já configurado)
# ORA-14016: índice LOCAL sobre um outbox antigo, ainda sem partição. O índice já existe ali e
# vira LOCAL na conversão feita por _ensure_outbox_partitioned, logo em seguida.
_LOCAL_INDEX_ON_PLAIN_TABLE = 14016
_COLUMN_EXISTS = 1430  # ORA-01430 (ALTER TABLE ... ADD de uma coluna que já existe)
_IGNORABLE_DDL = {_NAME_IN_USE, _SUPPLEMENTAL_LOG_EXISTS, _LOCAL_INDEX_ON_PLAIN_TABLE, _COLUMN_EXISTS}
_JOB_NOT_FOUND = 27475  # ORA-27475 (job inexistente ao tentar removê-lo)
_PURGE_JOB = "PIX_PURGE_OUTBOX"


def _plsql_blocks(path: str) -> list[str]:
    """Separa um arquivo SQL em blocos terminados por uma linha com só "/"."""
    text = resources.files("pix").joinpath(path).read_text(encoding="utf-8")
    blocks, current = [], []
    for line in text.splitlines():
        if line.strip() == "/":
            block = "\n".join(current).strip()
            if block:
                blocks.append(block)
            current = []
        elif current or not line.lstrip().startswith("--"):
            current.append(line)
    return blocks


def _ora_code(exc: Exception) -> int | None:
    err = exc.args[0] if exc.args else None
    return getattr(err, "code", None)


def _naive_utc(dt: datetime) -> datetime:
    """As colunas TIMESTAMP guardam UTC sem fuso."""
    return dt.astimezone(timezone.utc).replace(tzinfo=None) if dt.tzinfo else dt


def _utc(dt: datetime | None) -> datetime | None:
    return dt.replace(tzinfo=timezone.utc) if dt is not None else None


def _json(value):
    """Coluna IS JSON: o driver pode devolver texto ou o objeto já decodificado (Oracle 23ai+)."""
    if value is None or not isinstance(value, (str, bytes)):
        return value
    return json.loads(value) if value else None


def _dicts(cur) -> list[dict]:
    cols = [c[0].lower() for c in cur.description]
    return [dict(zip(cols, row)) for row in cur.fetchall()]


class OracleRepo:
    def __init__(self, settings: Settings) -> None:
        self.settings = settings
        self.pool = oracledb.create_pool(
            user=settings.oracle_user,
            password=settings.oracle_password,
            dsn=settings.oracle_dsn,
            min=1,
            max=10,
            increment=1,
            getmode=oracledb.POOL_GETMODE_WAIT,
        )

    def close(self) -> None:
        self.pool.close()

    # ---- DDL / seed ------------------------------------------------------
    def init_schema(self) -> None:
        sql = resources.files("pix").joinpath("sql/schema.sql").read_text(encoding="utf-8")
        sql = re.sub(r"--.*", "", sql)
        statements = [s.strip() for s in sql.split(";") if s.strip()]
        with self.pool.acquire() as conn, conn.cursor() as cur:
            for stmt in statements:
                try:
                    cur.execute(stmt)
                except oracledb.DatabaseError as exc:
                    if _ora_code(exc) not in _IGNORABLE_DDL:
                        raise
            self._ensure_outbox_partitioned(cur)
            for block in _plsql_blocks("sql/outbox_purge.sql"):
                cur.execute(block)
            self._schedule_outbox_purge(cur)

    @staticmethod
    def _ensure_outbox_partitioned(cur) -> None:
        """Recusa seguir com um outbox antigo, sem partição (criado antes da limpeza por partição).

        Não convertemos sozinhos: `ALTER TABLE ... MODIFY PARTITION BY ... ONLINE` copia as linhas
        e o Debezium não consegue ler essa cópia no redo log (a task falha e para). Testado com
        Debezium 3.8 nas estratégias online_catalog e redo_log_catalog.
        """
        cur.execute("SELECT COUNT(*) FROM user_part_tables WHERE table_name = 'OUTBOX'")
        if cur.fetchone()[0]:
            return
        raise RuntimeError(
            "A tabela OUTBOX existe sem partição por dia. Em desenvolvimento, recrie o banco "
            "(docker compose down -v). Em um banco que importa, siga 'Migrar um outbox sem "
            "partição' no README."
        )

    def _schedule_outbox_purge(self, cur) -> None:
        """Job diário no próprio Oracle (DBMS_SCHEDULER), recriado a cada init-db com a config atual."""
        s = self.settings
        try:
            cur.callproc("DBMS_SCHEDULER.DROP_JOB", [_PURGE_JOB, True])
        except oracledb.DatabaseError as exc:
            if _ora_code(exc) != _JOB_NOT_FOUND:
                raise
        if not s.outbox_purge_job:
            return
        only_published = 1 if s.outbox_mode == "polling" else 0
        cur.callproc("DBMS_SCHEDULER.CREATE_JOB", keyword_parameters={
            "job_name": _PURGE_JOB,
            "job_type": "PLSQL_BLOCK",
            # Valores inteiros vindos da configuração (validados como int), nunca texto livre.
            "job_action": (f"DECLARE n NUMBER; BEGIN purge_outbox({int(s.outbox_retention_days)}, "
                           f"{only_published}, n); END;"),
            "repeat_interval": "FREQ=DAILY;BYHOUR=3;BYMINUTE=0",
            "enabled": True,
            "comments": "Apaga partições antigas do outbox (servico_pix)",
        })

    def seed_demo(self) -> None:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.executemany(
                """MERGE INTO accounts a USING (SELECT :id id FROM dual) s ON (a.id = s.id)
                   WHEN NOT MATCHED THEN INSERT (id, holder, balance) VALUES (:id, :holder, :bal)""",
                [{"id": i, "holder": h, "bal": Decimal(b)} for i, h, b in DEMO_ACCOUNTS],
            )
            cur.executemany(
                """MERGE INTO pix_keys k USING (SELECT :kv kv FROM dual) s ON (k.key_value = s.kv)
                   WHEN NOT MATCHED THEN INSERT (key_value, account_id) VALUES (:kv, :acc)""",
                [{"kv": k, "acc": a} for k, a in DEMO_KEYS],
            )
            conn.commit()

    # ---- leitura ---------------------------------------------------------
    def get_key_account(self, key: str) -> int | None:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            conn.call_timeout = self.settings.db_call_timeout_ms
            cur.execute("SELECT account_id FROM pix_keys WHERE key_value = :k", k=key)
            row = cur.fetchone()
            return int(row[0]) if row else None

    def get_payment(self, e2e: str) -> Payment | None:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(_PAYMENT_SELECT + " WHERE end_to_end_id = :e", e=e2e)
            return self._to_payment(cur)

    @staticmethod
    def _to_payment(cur, replayed: bool = False) -> Payment | None:
        rows = _dicts(cur)
        if not rows:
            return None
        r = rows[0]
        return Payment(r["end_to_end_id"], r["status"], r["reason"], int(r["payer_account_id"]),
                       int(r["payee_account_id"]), r["payee_key"], money(r["amount"]),
                       _utc(r["created_at"]), replayed)

    # ---- ramo síncrono: UMA transação (pagamento + saldos + outbox) -----
    def execute_payment(self, d: PaymentDraft) -> Payment:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            conn.call_timeout = self.settings.db_call_timeout_ms
            try:
                cur.execute(
                    """INSERT INTO payments (end_to_end_id, idempotency_key, body_hash, payer_account_id,
                                             payee_account_id, payee_key, amount, description, status,
                                             correlation_id, created_at)
                       VALUES (:e2e, :idem, :h, :payer, :payee, :pkey, :amt, :descr, 'PENDING', :corr, :ts)""",
                    e2e=d.end_to_end_id, idem=d.idempotency_key, h=d.body_hash, payer=d.payer_account_id,
                    payee=d.payee_account_id, pkey=d.payee_key, amt=money(d.amount), descr=d.description,
                    corr=d.correlation_id, ts=_naive_utc(d.created_at),
                )
            except oracledb.IntegrityError as exc:
                conn.rollback()
                if _ora_code(exc) != _UNIQUE_VIOLATION:
                    raise
                # Repetição: devolve o resultado original (ou conflito se o corpo mudou).
                cur.execute(
                    _PAYMENT_SELECT.replace("FROM payments", ", body_hash FROM payments")
                    + " WHERE payer_account_id = :payer AND idempotency_key = :idem",
                    payer=d.payer_account_id, idem=d.idempotency_key,
                )
                rows = _dicts(cur)
                if not rows:  # colisão de e2e (praticamente impossível): deixa o erro subir
                    raise
                if rows[0]["body_hash"].strip() != d.body_hash:
                    raise IdempotencyConflict() from exc
                r = rows[0]
                return Payment(r["end_to_end_id"], r["status"], r["reason"], int(r["payer_account_id"]),
                               int(r["payee_account_id"]), r["payee_key"], money(r["amount"]),
                               _utc(r["created_at"]), True)

            # Trava as duas contas em ordem de id (evita deadlock em transferências cruzadas).
            cur.execute(
                "SELECT id, balance FROM accounts WHERE id IN (:a, :b) ORDER BY id FOR UPDATE",
                a=d.payer_account_id, b=d.payee_account_id,
            )
            balances = {int(i): b for i, b in cur.fetchall()}

            status, reason = ACSC, None
            if d.pre_reject_reason:
                status, reason = RJCT, d.pre_reject_reason
            elif d.payer_account_id not in balances:
                status, reason = RJCT, "PAYER_NOT_FOUND"
            elif d.payee_account_id not in balances:
                status, reason = RJCT, "PAYEE_NOT_FOUND"
            elif balances[d.payer_account_id] < d.amount:
                status, reason = RJCT, "INSUFFICIENT_FUNDS"
            else:
                cur.execute("UPDATE accounts SET balance = balance - :v WHERE id = :i",
                            v=d.amount, i=d.payer_account_id)
                cur.execute("UPDATE accounts SET balance = balance + :v WHERE id = :i",
                            v=d.amount, i=d.payee_account_id)

            cur.execute(
                "UPDATE payments SET status = :s, reason = :r, settled_at = :t WHERE end_to_end_id = :e",
                s=status, r=reason, t=_naive_utc(d.created_at) if status == ACSC else None, e=d.end_to_end_id,
            )
            etype, envelope = payment_event(d, status, reason)
            cur.execute(
                """INSERT INTO outbox (event_id, event_type, aggregate_id, payload, trace_parent)
                   VALUES (:eid, :et, :agg, :pl, :tp)""",
                eid=envelope["event_id"], et=etype, agg=str(d.payer_account_id), pl=json.dumps(envelope),
                tp=d.traceparent,
            )
            conn.commit()
            return Payment(d.end_to_end_id, status, reason, d.payer_account_id, d.payee_account_id,
                           d.payee_key, money(d.amount), d.created_at)

    # ---- outbox (relay com instância única; ver README) -----------------
    def fetch_unpublished(self, limit: int) -> list[OutboxRow]:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT seq, event_id, event_type, aggregate_id, payload, trace_parent FROM outbox
                   WHERE published_at IS NULL ORDER BY seq FETCH FIRST :n ROWS ONLY""",
                n=limit,
            )
            return [OutboxRow(int(s), e, t, a, p, tp) for s, e, t, a, p, tp in cur.fetchall()]

    def mark_published(self, seqs: list[int]) -> None:
        if not seqs:
            return
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.executemany("UPDATE outbox SET published_at = SYSTIMESTAMP WHERE seq = :s",
                            [{"s": s} for s in seqs])
            conn.commit()

    def pending_outbox(self) -> int:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM outbox WHERE published_at IS NULL")
            return int(cur.fetchone()[0])

    def purge_outbox(self, retention_days: int, only_published: bool) -> int:
        """Apaga as partições diárias com mais de `retention_days` dias; devolve quantas saíram.

        Mesmo código do job agendado (procedure `purge_outbox`). No modo polling, uma partição
        com evento ainda não publicado fica. Em CDC o Debezium já leu os INSERTs do redo log.
        """
        with self.pool.acquire() as conn, conn.cursor() as cur:
            dropped = cur.var(int)
            cur.callproc("purge_outbox", [retention_days, 1 if only_published else 0, dropped])
            return int(dropped.getvalue())

    # ---- consumidores idempotentes: efeito + registro na MESMA transação
    def _once(self, cur, consumer: str, event_id: str) -> bool:
        try:
            cur.execute("INSERT INTO processed_events (consumer, event_id) VALUES (:c, :e)",
                        c=consumer, e=event_id)
            return True
        except oracledb.IntegrityError as exc:
            if _ora_code(exc) != _UNIQUE_VIOLATION:
                raise
            return False

    def record_ledger(self, event_id, e2e, payer, payee, amount: Decimal) -> bool:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            if not self._once(cur, "ledger", event_id):
                conn.rollback()
                return False
            cur.executemany(
                """INSERT INTO ledger_entries (event_id, end_to_end_id, account_id, direction, amount)
                   VALUES (:e, :x, :a, :d, :v)""",
                [(event_id, e2e, payer, "DEBIT", amount), (event_id, e2e, payee, "CREDIT", amount)],
            )
            conn.commit()
            return True

    def record_notifications(self, event_id, e2e, items: list[tuple[int, str]]) -> bool:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            if not self._once(cur, "notifications", event_id):
                conn.rollback()
                return False
            cur.executemany(
                "INSERT INTO notifications (event_id, end_to_end_id, account_id, message) VALUES (:e, :x, :a, :m)",
                [(event_id, e2e, a, m) for a, m in items],
            )
            conn.commit()
            return True

    def save_aml_flag(self, event_id, e2e, rule_code, detail) -> bool:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            if not self._once(cur, "aml", event_id):
                conn.rollback()
                return False
            cur.execute(
                "INSERT INTO aml_flags (event_id, end_to_end_id, rule_code, detail) VALUES (:e, :x, :r, :d)",
                e=event_id, x=e2e, r=rule_code, d=detail,
            )
            conn.commit()
            return True

    def save_decision(self, event_id: str, dec: AiDecision) -> bool:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            if not self._once(cur, "fraud", event_id):
                conn.rollback()
                return False
            cur.execute(
                """INSERT INTO ai_decisions (event_id, end_to_end_id, risk_score, model_version,
                       policy_version, priority, action, reasons, summary, summary_source,
                       prompt_sha256, review_status, features)
                   VALUES (:e, :x, :rs, :mv, :pv, :pr, :ac, :re, :su, :ss, :ph, :st, :ft)""",
                e=event_id, x=dec.end_to_end_id, rs=dec.risk_score, mv=dec.model_version,
                pv=dec.policy_version, pr=dec.priority, ac=dec.action, re=json.dumps(dec.reasons),
                su=dec.summary[:1000], ss=dec.summary_source, ph=dec.prompt_sha256,
                st="PENDING_REVIEW" if dec.action == "OPEN_ALERT" else "NOT_REQUIRED",
                ft=json.dumps(dec.features) if dec.features else None,
            )
            conn.commit()
            return True

    def payer_stats(self, payer_id: int, payee_id: int, exclude_e2e: str, since: datetime,
                    before: datetime) -> PayerStats:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT NVL(AVG(amount), 0), COUNT(*),
                          COUNT(CASE WHEN created_at >= :since THEN 1 END),
                          COUNT(CASE WHEN payee_account_id = :payee THEN 1 END)
                   FROM payments
                   WHERE payer_account_id = :payer AND status = 'ACSC' AND end_to_end_id <> :e2e
                     AND created_at < :ts_to""",
                since=_naive_utc(since), ts_to=_naive_utc(before), payee=payee_id, payer=payer_id,
                e2e=exclude_e2e,
            )
            avg, n, recent, seen = cur.fetchone()
            return PayerStats(money(avg), int(n), int(recent), int(seen) > 0)

    def resolve_alert(self, alert_id: int, decision: str, analyst: str) -> bool:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(
                """UPDATE ai_decisions SET review_status = :d, reviewed_by = :a, reviewed_at = SYSTIMESTAMP
                   WHERE id = :i AND review_status = 'PENDING_REVIEW'""",
                d=decision, a=analyst, i=alert_id,
            )
            ok = cur.rowcount == 1
            conn.commit()
            return ok

    # ---- consultas -------------------------------------------------------
    def list_payments(self, limit: int = 50) -> list[dict]:
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(_PAYMENT_SELECT + " ORDER BY created_at DESC FETCH FIRST :n ROWS ONLY", n=limit)
            return [{"end_to_end_id": r["end_to_end_id"], "status": r["status"], "reason": r["reason"],
                     "payer_account_id": int(r["payer_account_id"]), "payee_key": r["payee_key"],
                     "amount": format(money(r["amount"]), "f"),
                     "created_at": _utc(r["created_at"]).isoformat()} for r in _dicts(cur)]

    def list_decisions(self, limit: int = 50, only_alerts: bool = False) -> list[dict]:
        where = "WHERE action = 'OPEN_ALERT'" if only_alerts else ""
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(
                f"""SELECT id, end_to_end_id, risk_score, priority, action, reasons, summary, summary_source,
                           review_status, model_version, policy_version, created_at
                    FROM ai_decisions {where} ORDER BY id DESC FETCH FIRST :n ROWS ONLY""",
                n=limit,
            )
            out = []
            for r in _dicts(cur):
                r["id"] = int(r["id"])
                r["risk_score"] = float(r["risk_score"]) if r["risk_score"] is not None else None
                r["reasons"] = _json(r["reasons"]) or []
                r["created_at"] = _utc(r["created_at"]).isoformat()
                out.append(r)
            return out

    def decisions_since(self, since: datetime) -> list[dict]:
        """Decisões criadas a partir de `since`, para a avaliação contínua do modelo.

        Leitura limitada às colunas usadas; com volume alto, crie um índice em created_at
        (ou particione ai_decisions por dia, como o outbox)."""
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute(
                """SELECT risk_score, priority, action, reasons, review_status, model_version, features,
                          created_at
                   FROM ai_decisions WHERE created_at >= :since""",
                since=_naive_utc(since),
            )
            out = []
            for r in _dicts(cur):
                r["risk_score"] = float(r["risk_score"]) if r["risk_score"] is not None else None
                r["reasons"] = _json(r["reasons"]) or []
                r["features"] = _json(r["features"])
                r["created_at"] = _utc(r["created_at"])
                out.append(r)
            return out

    def pending_alerts(self) -> list[dict]:
        """Alertas ainda sem revisão (qualquer data): tamanho e idade da fila."""
        with self.pool.acquire() as conn, conn.cursor() as cur:
            cur.execute("SELECT id, created_at FROM ai_decisions WHERE review_status = 'PENDING_REVIEW'")
            return [{"id": int(i), "created_at": _utc(c)} for i, c in cur.fetchall()]

    def stats(self) -> dict:
        q = {
            "payments_settled": "SELECT COUNT(*) FROM payments WHERE status = 'ACSC'",
            "payments_rejected": "SELECT COUNT(*) FROM payments WHERE status = 'RJCT'",
            "outbox_pending": "SELECT COUNT(*) FROM outbox WHERE published_at IS NULL",
            "ledger_entries": "SELECT COUNT(*) FROM ledger_entries",
            "notifications": "SELECT COUNT(*) FROM notifications",
            "aml_flags": "SELECT COUNT(*) FROM aml_flags",
            "ai_decisions": "SELECT COUNT(*) FROM ai_decisions",
            "alerts_pending": "SELECT COUNT(*) FROM ai_decisions WHERE review_status = 'PENDING_REVIEW'",
        }
        with self.pool.acquire() as conn, conn.cursor() as cur:
            out = {}
            for name, sql in q.items():
                cur.execute(sql)
                out[name] = int(cur.fetchone()[0])
            if self.settings.outbox_mode == "cdc":
                out["outbox_pending"] = None  # em CDC, published_at não é usado: o atraso fica no Debezium
            return out


_PAYMENT_SELECT = """SELECT end_to_end_id, status, reason, payer_account_id, payee_account_id,
                            payee_key, amount, created_at FROM payments"""
