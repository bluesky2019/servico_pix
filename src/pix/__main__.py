"""CLI: python -m pix <comando>."""

from __future__ import annotations

import argparse
import itertools
import json
import logging
import signal
import sys
import threading
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

from . import telemetry as tel
from .config import Settings
from .consumers import HANDLERS, Context
from .domain import ApiProblem, PixRequest
from .relay import relay_once

# (rótulo, pagador, chave do recebedor, valor, repetições). Cenários didáticos.
SCENARIOS = [
    ("Pix comum", 1, "bruno@exemplo.com", "120.00", 1),
    ("Mesmo Pix reenviado (idempotência)", 1, "bruno@exemplo.com", "120.00", 2),
    ("Saldo insuficiente", 4, "ana@exemplo.com", "5000.00", 1),
    ("Valor muito alto (regra dura + PLD)", 5, "ana@exemplo.com", "75000.00", 1),
    ("Rajada de Pix (velocidade)", 2, "carla@exemplo.com", "50.00", 7),
]


def _setup_logging() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")


def _stop_event() -> threading.Event:
    stop = threading.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    return stop


def cmd_init_db(settings: Settings, _args) -> None:
    from .repo_oracle import OracleRepo

    repo = OracleRepo(settings)
    repo.init_schema()
    repo.seed_demo()
    print("Esquema criado e dados de demonstração carregados.")
    repo.close()


def cmd_api(settings: Settings, args) -> None:
    import uvicorn

    uvicorn.run("pix.api:app_factory", factory=True, host=args.host, port=args.port, log_level="info")


def cmd_relay(settings: Settings, _args) -> None:
    from .kafka_io import KafkaPublisher
    from .relay import run_relay
    from .repo_base import build_repo

    if settings.outbox_mode == "cdc":
        # Com o Debezium publicando, um relay em paralelo duplicaria todos os eventos.
        raise SystemExit("PIX_OUTBOX_MODE=cdc: quem publica o outbox é o Debezium. "
                         "Use PIX_OUTBOX_MODE=polling para rodar o relay.")
    _setup_logging()
    tel.configure("pix-relay")
    try:
        run_relay(build_repo(settings), KafkaPublisher(settings), settings.topic, _stop_event())
    finally:
        tel.shutdown()


def cmd_purge_outbox(settings: Settings, args) -> None:
    """Roda agora a mesma limpeza do job diário (útil para testar ou sem DBMS_SCHEDULER)."""
    from .repo_base import build_repo

    days = args.retention_days if args.retention_days is not None else settings.outbox_retention_days
    only_published = settings.outbox_mode == "polling"
    n = build_repo(settings).purge_outbox(days, only_published)
    print(f"{n} partições diárias removidas do outbox (retenção de {days} dias"
          f"{', só dias sem evento pendente' if only_published else ''}).")


def cmd_consumer(settings: Settings, args) -> None:
    from .kafka_io import run_consumer
    from .repo_base import build_repo

    _setup_logging()
    tel.configure(f"pix-consumer-{args.group}")
    try:
        run_consumer(args.group, Context(build_repo(settings), settings), _stop_event())
    finally:
        tel.shutdown()


def cmd_evaluate_model(settings: Settings, args) -> int:
    """Avaliação do modelo: offline (gate de CI) ou contínua sobre as decisões gravadas."""
    from .ai import evaluation
    from .ai.model import RiskModel

    model = RiskModel()
    if args.offline:
        result = evaluation.offline(model, args.min_auc)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        return 0 if result["passed"] else 1

    from .repo_base import build_repo

    _setup_logging()
    tel.configure("pix-model-evaluator")
    repo, stop = build_repo(settings), _stop_event()
    fail_levels = {"never": set(), "alert": {"ALERT"}, "warn": {"WARN", "ALERT"}}[args.fail_on]
    try:
        while True:
            report = evaluation.run(repo, model, args.window_hours, args.label_days, args.baseline)
            evaluation.publish_metrics(report)
            if args.json:
                print(json.dumps(report.to_dict(), ensure_ascii=False), flush=True)
            else:
                _print_report(report)
            if not args.every:
                return 1 if report.status in fail_levels else 0
            if stop.wait(args.every):
                return 0
    finally:
        tel.shutdown()
        repo.close()


def _print_report(report) -> None:
    pct = lambda v: "—" if v is None else f"{v:.1%}"  # noqa: E731
    print(f"[modelo] {report.status} | janela {report.window_start} a {report.window_end} | "
          f"{report.decisions} decisões ({', '.join(f'{k}={v}' for k, v in report.model_versions.items()) or '—'})")
    print(f"  PSI do score: {report.score_psi if report.score_psi is not None else '—'} (contra {report.baseline})"
          f" | alertas: {pct(report.alert_rate)} | precisão: {pct(report.precision)}"
          f" em {report.reviewed} revisões | fila: {report.pending_review}")
    for c in report.checks:
        print(f"  - {c.name:<16} {c.status:<17} {c.detail}")


def cmd_simulate(settings: Settings, args) -> None:
    """Dispara os cenários contra a API HTTP em execução."""
    import httpx

    with httpx.Client(base_url=args.url, timeout=10) as http:
        for label, payer, key, amount, reps in SCENARIOS:
            idem = str(uuid.uuid4())
            for i in range(reps):
                # Repetições de "reenvio" usam a MESMA chave; a rajada usa chaves novas.
                k = idem if "reenviado" in label else str(uuid.uuid4())
                r = http.post("/pix", headers={"Idempotency-Key": k},
                              json={"payer_account_id": payer, "payee_key": key, "amount": amount})
                print(f"{label:<42} #{i + 1} -> HTTP {r.status_code} {r.json().get('status', r.json().get('title'))}"
                      f"{' (replay)' if r.headers.get('Idempotent-Replayed') else ''}")


def cmd_demo(settings: Settings, _args) -> None:
    """Roda os três ramos em um único processo, sem Docker (memória + barramento em processo)."""
    from .kafka_io import InProcessPublisher
    from .repo_memory import MemoryRepo
    from .service import PixService

    settings = replace(settings, backend="memory")
    tel.configure("pix-demo")
    repo = MemoryRepo()
    repo.seed_demo()
    ctx = Context(repo, settings)
    # Relógio determinístico: 14h (horário local) avançando 1 s por chamada, para a demo não
    # depender da hora real (o limite noturno rejeitaria o cenário de valor alto à noite).
    base = datetime.now(ZoneInfo(settings.timezone)).replace(hour=14, minute=0, second=0, microsecond=0)
    ticks = itertools.count()
    clock = lambda: (base + timedelta(seconds=next(ticks))).astimezone(timezone.utc)  # noqa: E731
    service, bus = PixService(repo, settings, clock), InProcessPublisher(ctx)
    for label, payer, key, amount, reps in SCENARIOS:
        idem = str(uuid.uuid4())
        for i in range(reps):
            try:
                p = service.pay(PixRequest(payer_account_id=payer, payee_key=key, amount=Decimal(amount)),
                                idem if "reenviado" in label else str(uuid.uuid4()), str(uuid.uuid4()))
                out = f"{p.status}{' (replay)' if p.replayed else ''}{f' {p.reason}' if p.reason else ''}"
            except ApiProblem as exc:
                out = f"erro {exc.status}: {exc.title}"
            print(f"[síncrono] {label:<38} #{i + 1} -> {out}")
    sent = 0
    while (n := relay_once(repo, bus, settings.topic)):
        sent += n
    print(f"\n[kafka] {sent} eventos publicados e entregues a {', '.join(HANDLERS)}")
    s = repo.stats()
    print(f"[ledger] {s['ledger_entries']} lançamentos | [notificações] {s['notifications']} "
          f"| [PLD] {s['aml_flags']} sinalizações")
    print(f"[IA] {s['ai_decisions']} decisões auditadas, {s['alerts_pending']} alertas para revisão humana:")
    for d in repo.list_decisions(20, only_alerts=True):
        print(f"   - {d['end_to_end_id']} prioridade={d['priority']} score={d['risk_score']} "
              f"motivos={','.join(d['reasons'])}")
    tel.shutdown()


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="pix", description="Serviço Pix (simulação): síncrono + Kafka + IA")
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("init-db", help="cria o esquema no Oracle e carrega dados de demonstração")
    a = sub.add_parser("api", help="sobe a API HTTP e o painel")
    a.add_argument("--host", default="127.0.0.1")
    a.add_argument("--port", type=int, default=8000)
    sub.add_parser("relay", help="publica o outbox no Kafka")
    po = sub.add_parser("purge-outbox", help="apaga agora as partições antigas do outbox (o job diário já faz isso)")
    po.add_argument("--retention-days", type=int, default=None,
                    help="padrão: PIX_OUTBOX_RETENTION_DAYS (2)")
    c = sub.add_parser("consumer", help="consome o tópico para um grupo")
    c.add_argument("--group", choices=sorted(HANDLERS), required=True)
    s = sub.add_parser("simulate", help="dispara cenários contra a API")
    s.add_argument("--url", default="http://127.0.0.1:8000")
    sub.add_parser("demo", help="roda tudo em um processo, sem Docker")
    e = sub.add_parser("evaluate-model", help="avalia o modelo de risco (drift, precisão, fila; ou offline)")
    e.add_argument("--offline", action="store_true", help="teste de regressão no conjunto sintético rotulado")
    e.add_argument("--min-auc", type=float, default=0.85, help="AUC mínima no modo --offline")
    e.add_argument("--window-hours", type=float, default=24, help="janela de drift e taxa de alertas")
    e.add_argument("--label-days", type=float, default=7, help="janela dos alertas revisados (precisão)")
    e.add_argument("--baseline", choices=["synthetic", "previous"], default="synthetic")
    e.add_argument("--every", type=float, default=0, help="repete a cada N segundos (0 = uma vez)")
    e.add_argument("--fail-on", choices=["never", "alert", "warn"], default="never",
                   help="código de saída 1 se o status for esse ou pior (execução única)")
    e.add_argument("--json", action="store_true")
    args = p.parse_args(argv)

    settings = Settings.from_env()
    rc = {"init-db": cmd_init_db, "api": cmd_api, "relay": cmd_relay, "purge-outbox": cmd_purge_outbox,
          "consumer": cmd_consumer, "simulate": cmd_simulate, "demo": cmd_demo,
          "evaluate-model": cmd_evaluate_model}[args.cmd](settings, args)
    return rc or 0


if __name__ == "__main__":
    sys.exit(main())

