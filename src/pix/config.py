"""Configuração por variáveis de ambiente (12-factor)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from decimal import Decimal


def _bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    return default if raw is None else raw.strip().lower() in {"1", "true", "yes", "on"}


def _non_negative(name: str, default: int) -> int:
    value = int(os.getenv(name, default))
    if value < 0:
        raise ValueError(f"{name} não pode ser negativo: {value}")
    return value


def _outbox_mode(raw: str) -> str:
    mode = raw.strip().lower()
    if mode not in {"polling", "cdc"}:
        raise ValueError(f"PIX_OUTBOX_MODE inválido: {raw!r} (use 'polling' ou 'cdc')")
    return mode


def _event_format(raw: str) -> str:
    fmt = raw.strip().lower()
    if fmt not in {"avro", "json"}:
        raise ValueError(f"PIX_EVENT_FORMAT inválido: {raw!r} (use 'avro' ou 'json')")
    return fmt


@dataclass(frozen=True)
class Settings:
    # Infra
    backend: str = "oracle"  # "oracle" | "memory" (memory só para testes e demo)
    oracle_user: str = "pix"
    oracle_password: str = "pix_dev_pwd"
    oracle_dsn: str = "localhost:1521/FREEPDB1"
    db_call_timeout_ms: int = 3000  # teto de espera do ramo síncrono
    kafka_bootstrap: str = "localhost:9092"
    topic: str = "pix.payments"
    dlt_topic: str = "pix.payments.dlt"
    # Como o outbox chega ao Kafka: "polling" (`pix relay`) ou "cdc" (Debezium lê o redo log do Oracle).
    outbox_mode: str = "polling"
    outbox_retention_days: int = 2  # partições diárias do outbox mais velhas que isso são apagadas
    outbox_purge_job: bool = True  # agenda a limpeza diária no Oracle (DBMS_SCHEDULER) no init-db
    # Formato dos eventos: "avro" (Schema Registry) ou "json" (legado, para migrar aos poucos).
    # Os consumidores leem os dois; isto só escolhe como o produtor grava.
    event_format: str = "avro"
    schema_registry_url: str = "http://localhost:8081"  # "mock://nome" = registry em memória
    schema_registry_basic_auth: str | None = None  # "usuario:senha", se o Registry exigir
    schema_auto_register: bool = False  # em produção, registre antes com `pix schemas register`
    schema_compatibility: str = "FULL_TRANSITIVE"

    # Domínio (valores ilustrativos de simulação, não são regras oficiais)
    ispb: str = "99999999"
    timezone: str = "America/Sao_Paulo"
    night_start_hour: int = 20
    night_end_hour: int = 6
    night_limit: Decimal = Decimal("1000.00")

    # Ramo de IA + política determinística
    ai_enabled: bool = True  # kill switch do modelo
    llm_summary_enabled: bool = False  # resumo por LLM é opcional
    anthropic_model: str = "claude-sonnet-5-5"
    review_threshold: float = 0.60
    high_threshold: float = 0.85
    high_value: Decimal = Decimal("50000.00")
    velocity_limit: int = 5  # pagamentos liquidados nos últimos 10 min
    aml_threshold: Decimal = Decimal("50000.00")

    @classmethod
    def from_env(cls) -> "Settings":
        d = cls()
        return cls(
            backend=os.getenv("PIX_BACKEND", d.backend),
            oracle_user=os.getenv("ORACLE_USER", d.oracle_user),
            oracle_password=os.getenv("ORACLE_PASSWORD", d.oracle_password),
            oracle_dsn=os.getenv("ORACLE_DSN", d.oracle_dsn),
            db_call_timeout_ms=int(os.getenv("DB_CALL_TIMEOUT_MS", d.db_call_timeout_ms)),
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", d.kafka_bootstrap),
            topic=os.getenv("PIX_TOPIC", d.topic),
            dlt_topic=os.getenv("PIX_DLT_TOPIC", d.dlt_topic),
            outbox_mode=_outbox_mode(os.getenv("PIX_OUTBOX_MODE", d.outbox_mode)),
            outbox_retention_days=_non_negative("PIX_OUTBOX_RETENTION_DAYS", d.outbox_retention_days),
            outbox_purge_job=_bool("PIX_OUTBOX_PURGE_JOB", d.outbox_purge_job),
            event_format=_event_format(os.getenv("PIX_EVENT_FORMAT", d.event_format)),
            schema_registry_url=os.getenv("SCHEMA_REGISTRY_URL", d.schema_registry_url).strip(),
            schema_registry_basic_auth=os.getenv("SCHEMA_REGISTRY_BASIC_AUTH") or None,
            schema_auto_register=_bool("SCHEMA_REGISTRY_AUTO_REGISTER", d.schema_auto_register),
            schema_compatibility=os.getenv("SCHEMA_COMPATIBILITY", d.schema_compatibility).strip().upper(),
            ispb=os.getenv("PIX_ISPB", d.ispb),
            timezone=os.getenv("PIX_TZ", d.timezone),
            night_limit=Decimal(os.getenv("PIX_NIGHT_LIMIT", str(d.night_limit))),
            ai_enabled=_bool("AI_ENABLED", d.ai_enabled),
            llm_summary_enabled=_bool("LLM_SUMMARY_ENABLED", d.llm_summary_enabled),
            anthropic_model=os.getenv("ANTHROPIC_MODEL", d.anthropic_model),
            review_threshold=float(os.getenv("AI_REVIEW_THRESHOLD", d.review_threshold)),
            high_threshold=float(os.getenv("AI_HIGH_THRESHOLD", d.high_threshold)),
            high_value=Decimal(os.getenv("POLICY_HIGH_VALUE", str(d.high_value))),
            velocity_limit=int(os.getenv("POLICY_VELOCITY_LIMIT", d.velocity_limit)),
            aml_threshold=Decimal(os.getenv("AML_THRESHOLD", str(d.aml_threshold))),
        )
