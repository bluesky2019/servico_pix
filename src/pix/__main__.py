"""CLI: python -m pix <comando>."""

from __future__ import annotations

import argparse
import itertools
import logging
import signal
import sys
import threading
import uuid
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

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
    run_relay(build_repo(settings), KafkaPublisher(settings), settings.topic, _stop_event())


def cmd_purge_outbox(settings: Settings, args) -> None:
    """Roda agora a mesma limpeza do job diário (útil para testar ou sem DBMS_SCHEDULER)."""
    from .repo_base import build_repo

    days = args.retention_days if args.retention_days is not None else settings.outbox_retention_days
    only_published = settings.outbox_mode == "polling"
    n = build_repo(settings).purge_outbox(days, only_published)
    print(f"{n} partições diárias removidas do outbox (retenção de {days} dias"
          f"{', só dias sem evento pendente' if only_published else ''}).")


def cmd_schemas(settings: Settings, args) -> None:
    """Governança do esquema: `check` (compatibilidade, local e opcionalmente no Registry) e
    `register` (registra as versões em ordem e fixa a regra de compatibilidade do subject)."""
    from .events import registry_client, schema_history, subject_for
    from .schema_compat import check_history

    subject, level = subject_for(settings.topic), settings.schema_compatibility
    history = schema_history(subject)
    versions = [s for _, s in history]
    problems = check_history(versions, level)
    if problems:
        raise SystemExit(f"{subject}: versões locais incompatíveis ({level}):\n  " + "\n  ".join(problems))
    print(f"{subject}: {len(versions)} versão(ões) local(is), compatíveis entre si ({level}).")
    if args.action == "check" and not args.registry:
        return

    from confluent_kafka.schema_registry import Schema, SchemaRegistryError

    client = registry_client(settings.schema_registry_url, settings.schema_registry_basic_auth)
    latest = Schema(versions[-1], "AVRO")
    if args.action == "check":
        try:
            ok = client.test_compatibility(subject, latest)
        except SchemaRegistryError as exc:
            if exc.error_code != 40401:  # subject ainda não existe: qualquer esquema serve
                raise
            ok = True
        if not ok:
            raise SystemExit(f"{subject}: o Registry recusaria a v{len(versions)} (regra do subject).")
        print(f"{subject}: o Registry em {settings.schema_registry_url} aceita a v{len(versions)}.")
        return

    client.set_compatibility(subject, level)
    for n, text in history:
        try:
            schema_id = client.register_schema(subject, Schema(text, "AVRO"), normalize_schemas=True)
        except SchemaRegistryError as exc:
            raise SystemExit(f"{subject}: o Registry recusou a v{n}: {exc}") from exc
        print(f"{subject}: v{n} registrada (id {schema_id}).")
    print(f"{subject}: compatibilidade {level}.")


def cmd_consumer(settings: Settings, args) -> None:
    from .kafka_io import run_consumer
    from .repo_base import build_repo

    _setup_logging()
    run_consumer(args.group, Context(build_repo(settings), settings), _stop_event())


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
    from .events import build_codec
    from .kafka_io import InProcessPublisher
    from .repo_memory import MemoryRepo
    from .service import PixService

    # Registry em memória: a demo grava e lê Avro de verdade, com id de esquema, sem Docker.
    settings = replace(settings, backend="memory", schema_registry_url="mock://pix-demo")
    codec = build_codec(settings)
    codec.warm_up()
    repo = MemoryRepo(codec)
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
    print(f"\n[kafka] {sent} eventos publicados ({codec.format}, subject {codec.subject}) "
          f"e entregues a {', '.join(HANDLERS)}")
    s = repo.stats()
    print(f"[ledger] {s['ledger_entries']} lançamentos | [notificações] {s['notifications']} "
          f"| [PLD] {s['aml_flags']} sinalizações")
    print(f"[IA] {s['ai_decisions']} decisões auditadas, {s['alerts_pending']} alertas para revisão humana:")
    for d in repo.list_decisions(20, only_alerts=True):
        print(f"   - {d['end_to_end_id']} prioridade={d['priority']} score={d['risk_score']} "
              f"motivos={','.join(d['reasons'])}")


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
    sc = sub.add_parser("schemas", help="confere e registra o esquema Avro dos eventos no Schema Registry")
    sc.add_argument("action", choices=["check", "register"])
    sc.add_argument("--registry", action="store_true", help="check: pergunta também ao Schema Registry")
    c = sub.add_parser("consumer", help="consome o tópico para um grupo")
    c.add_argument("--group", choices=sorted(HANDLERS), required=True)
    s = sub.add_parser("simulate", help="dispara cenários contra a API")
    s.add_argument("--url", default="http://127.0.0.1:8000")
    sub.add_parser("demo", help="roda tudo em um processo, sem Docker")
    args = p.parse_args(argv)

    settings = Settings.from_env()
    {"init-db": cmd_init_db, "api": cmd_api, "relay": cmd_relay, "purge-outbox": cmd_purge_outbox,
     "schemas": cmd_schemas, "consumer": cmd_consumer, "simulate": cmd_simulate,
     "demo": cmd_demo}[args.cmd](settings, args)
    return 0


if __name__ == "__main__":
    sys.exit(main())

