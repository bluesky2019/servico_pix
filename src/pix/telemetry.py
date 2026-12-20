"""Observabilidade: métricas e tracing com OpenTelemetry.

O código do serviço só usa a API do OpenTelemetry (`opentelemetry-api`), que sem SDK é um
no-op barato. O SDK e o exportador OTLP vêm do extra `[otel]` e só são ligados por
`configure()` quando há um destino configurado (OTEL_EXPORTER_OTLP_ENDPOINT, as variáveis
por sinal, ou PIX_OTEL_CONSOLE=true). Sem isso, nada é exportado e nada quebra.

Cardinalidade e privacidade: atributos de MÉTRICA são só valores de domínio fechado (status,
motivo, grupo, prioridade, versão do modelo). Nunca chave Pix, conta, valor ou end_to_end_id
em métrica. Nos spans vai o end_to_end_id (identificador técnico do pagamento), nunca chave Pix,
conta ou valor.

O contexto do trace atravessa o outbox: o ramo síncrono grava o `traceparent` (W3C) na linha
do outbox, o relay ou o Debezium o levam como cabeçalho Kafka e o consumidor continua o trace.
"""

from __future__ import annotations

import logging
import os
import threading
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Iterator

from opentelemetry import metrics, trace
from opentelemetry.propagate import extract, inject
from opentelemetry.trace import SpanKind, Status, StatusCode

from . import __version__

log = logging.getLogger(__name__)

tracer = trace.get_tracer("pix", __version__)
meter = metrics.get_meter("pix", __version__)

# Limites dos histogramas (os padrões do OTel vão até 10 000, pensados para milissegundos).
DURATION_BUCKETS = (0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)
LAG_BUCKETS = (0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900)
SCORE_BUCKETS = tuple(round(i / 10, 1) for i in range(1, 10))

# ---- instrumentos (criados uma vez; viram no-op sem SDK) --------------------
payments = meter.create_counter("pix.payments", description="Pagamentos processados pelo ramo síncrono")
payment_duration = meter.create_histogram(
    "pix.payment.duration", unit="s", description="Tempo do ramo síncrono (validação + transação no banco)",
    explicit_bucket_boundaries_advisory=DURATION_BUCKETS)
outbox_published = meter.create_counter("pix.outbox.published", description="Eventos do outbox confirmados pelo broker")
outbox_unconfirmed = meter.create_counter(
    "pix.outbox.unconfirmed", description="Eventos do outbox sem confirmação (serão reenviados)")
relay_batch_duration = meter.create_histogram(
    "pix.relay.batch.duration", unit="s", description="Tempo de um ciclo do relay (ler + publicar + marcar)",
    explicit_bucket_boundaries_advisory=DURATION_BUCKETS)
consumer_events = meter.create_counter("pix.consumer.events", description="Eventos tratados por grupo e resultado")
consumer_duration = meter.create_histogram(
    "pix.consumer.duration", unit="s", description="Tempo do handler de cada grupo (com retries)",
    explicit_bucket_boundaries_advisory=DURATION_BUCKETS)
event_lag = meter.create_histogram(
    "pix.event.lag", unit="s", description="Atraso de ponta a ponta: occurred_at do evento até o consumidor",
    explicit_bucket_boundaries_advisory=LAG_BUCKETS)
ai_risk_score = meter.create_histogram(
    "pix.ai.risk_score", description="Distribuição do score de risco do modelo",
    explicit_bucket_boundaries_advisory=SCORE_BUCKETS)
ai_decisions = meter.create_counter("pix.ai.decisions", description="Decisões da política (prioridade e ação)")
ai_alerts_resolved = meter.create_counter("pix.ai.alerts.resolved", description="Alertas revisados por analistas")


# ---- gauges observáveis: o valor vem de uma função registrada depois -------
class _Gauges:
    """Guarda os últimos valores e entrega ao SDK quando ele coleta (sem thread própria)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._values: dict[str, list[tuple[float, dict]]] = {}

    def set(self, name: str, points: list[tuple[float, dict]]) -> None:
        with self._lock:
            self._values[name] = list(points)

    def callback(self, name: str):
        def _cb(_options):
            with self._lock:
                points = list(self._values.get(name, ()))
            return [metrics.Observation(v, attrs) for v, attrs in points]
        return _cb


gauges = _Gauges()
for _name, _desc in [
    ("pix.outbox.pending", "Eventos no outbox ainda não publicados (modo polling)"),
    ("pix.model.score_psi", "PSI do score: janela atual contra a referência"),
    ("pix.model.feature_psi", "PSI de cada atributo de entrada: janela atual contra a referência"),
    ("pix.model.alert_rate", "Fração das decisões da janela que abriram alerta"),
    ("pix.model.alert_precision", "Alertas confirmados como fraude / alertas revisados (janela)"),
    ("pix.model.labels", "Alertas revisados na janela (base da precisão)"),
    ("pix.model.review_backlog", "Alertas aguardando revisão humana"),
    ("pix.model.oldest_pending_age", "Idade em segundos do alerta pendente mais antigo"),
    ("pix.model.health", "Resultado da avaliação: 0 OK, 1 WARN, 2 ALERT, -1 dados insuficientes"),
]:
    meter.create_observable_gauge(_name, callbacks=[gauges.callback(_name)], description=_desc)


# ---- contexto do trace através do outbox e do Kafka -------------------------
def current_traceparent() -> str | None:
    """`traceparent` W3C do span atual (None sem trace ativo ou sem SDK)."""
    carrier: dict[str, str] = {}
    inject(carrier)
    return carrier.get("traceparent")


def context_from_traceparent(traceparent: str | None):
    return extract({"traceparent": traceparent} if traceparent else {})


def traceparent_from_headers(headers) -> str | None:
    """Lê o `traceparent` dos cabeçalhos de uma mensagem Kafka (lista de pares ou None)."""
    for k, v in headers or ():
        if k == "traceparent" and v:
            return v.decode() if isinstance(v, bytes) else str(v)
    return None


@contextmanager
def consumer_span(group: str, event: dict, traceparent: str | None) -> Iterator[trace.Span]:
    """Span do consumidor como filho do span que gravou o evento no outbox."""
    attrs = {
        "messaging.system": "kafka",
        "messaging.operation.type": "process",
        "messaging.consumer.group.name": f"pix-{group}",
        "messaging.message.id": event.get("event_id", ""),
        "pix.event_type": event.get("type", ""),
        "pix.end_to_end_id": (event.get("data") or {}).get("end_to_end_id", ""),
    }
    with tracer.start_as_current_span(f"process pix.payments {group}", context=context_from_traceparent(traceparent),
                                      kind=SpanKind.CONSUMER, attributes=attrs) as span:
        yield span


@contextmanager
def producer_span(topic: str, event_id: str, traceparent: str | None) -> Iterator[str | None]:
    """Span de envio de um evento do outbox, filho de quem o gravou. Entrega o `traceparent`
    deste span para ir no cabeçalho da mensagem (o consumidor vira filho do envio)."""
    with tracer.start_as_current_span(f"send {topic}", context=context_from_traceparent(traceparent),
                                      kind=SpanKind.PRODUCER,
                                      attributes={"messaging.system": "kafka",
                                                  "messaging.destination.name": topic,
                                                  "messaging.operation.type": "send",
                                                  "messaging.message.id": event_id}):
        yield current_traceparent() or traceparent


def record_event_lag(group: str, event: dict, now: datetime | None = None) -> None:
    try:
        occurred = datetime.fromisoformat(event["occurred_at"])
    except (KeyError, TypeError, ValueError):
        return
    now = now or datetime.now(timezone.utc)
    event_lag.record(max((now - occurred).total_seconds(), 0.0), {"group": group})


def mark_error(span: trace.Span, exc: BaseException) -> None:
    span.record_exception(exc)
    span.set_status(Status(StatusCode.ERROR, type(exc).__name__))


# ---- ligação do SDK ----------------------------------------------------------
_configured = False
_injected = False  # exportadores injetados (testes): o provedor vive o processo todo


def _wants_export() -> bool:
    if os.getenv("OTEL_SDK_DISABLED", "").strip().lower() == "true":
        return False
    return any(os.getenv(v) for v in (
        "OTEL_EXPORTER_OTLP_ENDPOINT", "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
        "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")) or os.getenv("PIX_OTEL_CONSOLE", "").lower() == "true"


def configure(service_name: str, span_exporter=None, metric_reader=None) -> bool:
    """Liga o SDK uma vez por processo. Devolve True se ligou.

    `span_exporter`/`metric_reader` são para testes (exportadores em memória). Fora disso, o
    destino vem das variáveis padrão OTEL_* (endpoint, cabeçalhos, sampler, atributos de recurso).
    """
    global _configured, _injected
    if _configured:
        return True
    if span_exporter is None and metric_reader is None and not _wants_export():
        return False
    try:
        from opentelemetry.sdk.metrics import MeterProvider
        from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
        from opentelemetry.sdk.resources import Resource
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import BatchSpanProcessor, SimpleSpanProcessor
    except ImportError:
        log.warning("OpenTelemetry pedido, mas o SDK não está instalado: pip install 'servico-pix[otel]'")
        return False

    resource = Resource.create({"service.name": os.getenv("OTEL_SERVICE_NAME", service_name),
                                "service.version": __version__,
                                "service.namespace": "servico-pix"})
    console = os.getenv("PIX_OTEL_CONSOLE", "").lower() == "true"
    tp = TracerProvider(resource=resource)  # sampler: OTEL_TRACES_SAMPLER (padrão parentbased_always_on)
    if span_exporter is not None:
        tp.add_span_processor(SimpleSpanProcessor(span_exporter))
    else:
        tp.add_span_processor(BatchSpanProcessor(_span_exporter(console)))
    readers = [metric_reader] if metric_reader is not None else [
        PeriodicExportingMetricReader(_metric_exporter(console))]
    trace.set_tracer_provider(tp)
    metrics.set_meter_provider(MeterProvider(resource=resource, metric_readers=readers))
    _configured = True
    _injected = span_exporter is not None or metric_reader is not None
    log.info("OpenTelemetry ligado (serviço %s)", resource.attributes["service.name"])
    return True


def _span_exporter(console: bool):
    if console:
        from opentelemetry.sdk.trace.export import ConsoleSpanExporter
        return ConsoleSpanExporter()
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    return OTLPSpanExporter()


def _metric_exporter(console: bool):
    if console:
        from opentelemetry.sdk.metrics.export import ConsoleMetricExporter
        return ConsoleMetricExporter()
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    return OTLPMetricExporter()


def instrument_fastapi(app) -> None:
    """Spans de servidor HTTP (rota, status) se a instrumentação estiver instalada."""
    try:
        from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    except ImportError:
        return
    FastAPIInstrumentor.instrument_app(app, excluded_urls="health,metrics")


def shutdown() -> None:
    """Esvazia os buffers antes de o processo sair (spans em lote e a última leitura de métricas).

    O SDK já faz isso num atexit; chamar aqui garante a entrega também quando o processo sai por
    sinal tratado. Com exportadores injetados (testes) não desliga nada."""
    if _injected:
        return
    for provider in (trace.get_tracer_provider(), metrics.get_meter_provider()):
        stop = getattr(provider, "shutdown", None)
        if stop is not None:
            try:
                stop()
            except Exception:  # noqa: BLE001 - sair não pode falhar por causa do exportador
                log.debug("falha ao desligar o provedor OTel", exc_info=True)
