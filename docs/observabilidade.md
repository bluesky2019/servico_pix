# Observabilidade e avaliação contínua do modelo

Este documento cobre três coisas: **tracing** (seguir um Pix do HTTP até o último consumidor),
**métricas** (com alertas no Prometheus) e **avaliação contínua do modelo de risco** (drift,
precisão pelos rótulos dos analistas e um gate de regressão no CI).

## Desenho em uma figura

```
 cliente ──HTTP──▶ pix-api ──(1 transação)──▶ Oracle: payments + outbox(trace_parent)
                    │ span "POST /pix" > "pix.pay"                 │
                    │                                              ▼
                    │                     polling: pix-relay  ou  CDC: Debezium
                    │                     span "send pix.payments"   (copia TRACE_PARENT)
                    │                                              │  cabeçalho Kafka "traceparent"
                    ▼                                              ▼
            OTLP ─▶ OpenTelemetry Collector ◀── OTLP ── pix-consumer-{ledger,notifications,aml,fraud}
                    │  traces ─▶ Jaeger (:16686)        span "process pix.payments <grupo>"
                    │  métricas ─▶ :8889 ─▶ Prometheus (:9090) + regras em docker/observability/alerts.yml
                    ▲
            pix-model-evaluator (`pix evaluate-model --every 900`) ── gauges pix.model.*
```

### Decisões e por quê

| Decisão | Motivo | O que custa |
|---|---|---|
| Código usa só `opentelemetry-api`; SDK e exportador no extra `[otel]` | Sem SDK a API é no-op: testes, demo e quem não quer telemetria não pagam nada | Uma dependência a mais no núcleo (pequena, sem dependências nativas) |
| Configuração pelas variáveis padrão `OTEL_*` | Funciona com qualquer backend OTLP (Collector, Grafana, Datadog, Honeycomb) sem mudar código | Nenhum |
| Exportar via **OTLP/HTTP para um Collector** | O Collector faz lote, filtro de dados sensíveis e roteamento; o serviço não conhece o backend | Um processo a mais |
| `traceparent` gravado **na linha do outbox** (coluna `TRACE_PARENT`) | O outbox quebra a pilha de chamadas: sem isso, cada consumidor começaria um trace novo. Uma coluna funciona igual no relay e no Debezium (`table.fields.additional.placement`) | 55 bytes por evento; uma coluna nova num banco antigo (veja migração) |
| `traceparent` vai em **cabeçalho Kafka**, não no corpo do evento | O contrato do evento (e o futuro Schema Registry) não muda | Nenhum |
| No relay, um span `send` por evento, filho do `pix.pay` | Mostra no Jaeger quanto tempo o evento ficou parado no outbox | Spans a mais no relay (amostragem resolve) |
| Avaliação do modelo num **processo separado e periódico** | Não pesa no consumidor de fraude; drift é estatística de janela, não de evento | Atraso de até um intervalo para detectar |

## Como rodar

```bash
pip install -e ".[ai,otel]"
docker compose --profile observability up -d          # Collector, Jaeger e Prometheus
export OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318

python -m pix demo                                    # o jeito mais rápido de ver um trace completo
# ou a opção B do README (api, relay, consumers): cada processo vira um serviço no Jaeger

python -m pix evaluate-model --every 900              # avaliação contínua a cada 15 min
```

- Jaeger: <http://localhost:16686> (serviços `pix-api`, `pix-relay`, `pix-consumer-*`, `pix-demo`).
- Prometheus: <http://localhost:9090> (aba *Alerts* mostra as regras).
- Sem servidor: `PIX_OTEL_CONSOLE=true` imprime spans e métricas no terminal.
- Produção: `OTEL_TRACES_SAMPLER=parentbased_traceidratio` e `OTEL_TRACES_SAMPLER_ARG=0.1`
  (o consumidor respeita a decisão de amostragem de quem gravou o evento).

## Tracing

Um Pix gera um trace com estes spans (validado com o Collector 0.167 e o Jaeger 2.23):

| Span | Tipo | Processo | Atributos principais |
|---|---|---|---|
| `POST /pix` | SERVER | api | rota, status HTTP (instrumentação automática do FastAPI) |
| `pix.pay` | INTERNAL | api | `pix.end_to_end_id`, `pix.status`, `pix.replayed`, `pix.correlation_id` |
| `send pix.payments` | PRODUCER | relay | `messaging.message.id` (= `event_id`) |
| `process pix.payments <grupo>` | CONSUMER | consumer | grupo, `event_id`, `pix.event_type`, `pix.end_to_end_id`; no fraude: `pix.ai.risk_score`, `pix.ai.priority` |

No modo CDC não há span `send` (o Debezium não emite spans): o consumidor fica filho direto do
`pix.pay`, porque o Debezium copia o `TRACE_PARENT` gravado pelo serviço.

**Privacidade.** Spans e métricas nunca levam chave Pix, número de conta ou valor. O
`end_to_end_id` vai nos spans (é o identificador técnico que o suporte usa para achar o trace).
Um teste (`test_span_nao_leva_chave_pix_nem_valor`) garante isso, e o Collector ainda apaga
`pix.payee_key`/`pix.amount` por precaução.

### Migração de um banco existente

O `pix init-db` acrescenta as colunas `outbox.trace_parent` e `ai_decisions.features` em bancos
criados antes (os erros de "já existe" são ignorados). Um evento gravado antes da coluna só
perde a ligação com o trace de origem: o consumidor abre um trace novo.

No **modo CDC**, faça a alteração com o conector parado, para o Debezium registrar a coluna nova
antes de ler linhas que a usam:

```bash
curl -X PUT localhost:8083/connectors/pix-outbox/pause
python -m pix init-db
curl -X PUT localhost:8083/connectors/pix-outbox/resume
# e atualize o conector com o docker/debezium/pix-outbox-connector.json novo (cabeçalho traceparent)
```

Isso é um `ADD COLUMN` comum. Não use `ALTER TABLE ... MODIFY PARTITION ... ONLINE` na tabela
capturada: isso derruba a task do conector (veja o README).

## Métricas

Nomes no OpenTelemetry → no Prometheus (o Collector troca `.` por `_`, acrescenta `_total` em
contadores e `_seconds` quando a unidade é segundo).

| Métrica (Prometheus) | Tipo | Rótulos | Para que serve |
|---|---|---|---|
| `pix_payments_total` | contador | `status` (ACSC, RJCT, ERROR), `reason`, `replayed`, `error_type` (client, internal; só em ERROR) | taxa de Pix, rejeições por motivo, erros de validação × erros internos |
| `pix_payment_duration_seconds` | histograma | — | latência do ramo síncrono (SLO do cliente) |
| `pix_outbox_published_total` / `pix_outbox_unconfirmed_total` | contador | — | vazão do relay e reenvios |
| `pix_outbox_pending` | gauge | — | eventos parados no outbox (polling) |
| `pix_relay_batch_duration_seconds` | histograma | — | ciclo do relay |
| `pix_consumer_events_total` | contador | `group`, `event_type`, `outcome` (ok, dlt, malformed) | erros e DLT por consumidor |
| `pix_consumer_duration_seconds` | histograma | `group` | tempo de cada handler |
| `pix_event_lag_seconds` | histograma | `group` | **atraso de ponta a ponta**: do `occurred_at` até o consumidor |
| `pix_ai_risk_score` | histograma | `model_version` | distribuição do score, ao vivo |
| `pix_ai_decisions_total` | contador | `priority`, `action`, `model_version` | volume de alertas |
| `pix_ai_alerts_resolved_total` | contador | `decision` | ritmo de revisão humana |
| `pix_model_*` | gauge | (veja abaixo) | resultado da última avaliação do modelo |

Todo processo também recebe o rótulo `job` = `servico-pix/<serviço>`.

Regras de alerta em [`docker/observability/alerts.yml`](../docker/observability/alerts.yml):
latência p99 > 1 s, erro interno > 1 %, outbox acumulando, consumidor atrasado (p95 > 60 s),
eventos na DLT e os cinco alertas do modelo descritos a seguir. Os limites são ilustrativos.

## Avaliação contínua do modelo

O modelo de risco (IsolationForest treinado em dados sintéticos) **só ordena casos para revisão
humana**; a política determinística decide se abre alerta. Por isso a avaliação olha três coisas:

### 1. Os dados mudaram? (drift, sem rótulo)

PSI (*Population Stability Index*) do score e de cada atributo de entrada (valor, razão sobre o
histórico, transações em 10 min, madrugada, recebedor novo), comparando a janela atual (padrão:
24 h) com uma referência:

- `--baseline synthetic` (padrão): a distribuição para a qual o modelo foi treinado;
- `--baseline previous`: as 24 h anteriores. Use quando o tráfego real já for diferente do
  sintético e o que interessa é mudança brusca.

Convenção: PSI < 0,10 estável; 0,10 a 0,25 atenção (WARN); ≥ 0,25 mudança relevante (ALERT).
Abaixo de 50 decisões na janela, o PSI é ruído e o resultado é `INSUFFICIENT_DATA`.

Para isso, cada decisão grava os atributos de entrada em `ai_decisions.features` (JSON). Isso
também serve de auditoria ("o modelo viu o quê?") e de base para retreino.

### 2. O modelo acerta? (com rótulo)

Os rótulos vêm da revisão dos analistas (`CONFIRMED_FRAUD` ou `FALSE_POSITIVE`). A janela de
rótulos é mais longa (padrão: 7 dias) porque a revisão chega com atraso.

- **Precisão dos alertas** = confirmados / revisados. Abaixo de 30 %: WARN; abaixo de 15 %: ALERT
  (com pelo menos 20 revisões).
- **Precisão só do modelo**: alertas abertos sem nenhuma regra dura junto (`R_*`). Separa o
  mérito do modelo do mérito das regras.

**Limite importante:** só alertas recebem rótulo. Não dá para medir recall (fraudes que o modelo
deixou passar) com esses dados; elas aparecem por outros canais (contestação, MED). Quando houver
esse retorno, ele entra como um segundo tipo de rótulo.

### 3. A operação aguenta?

- **Taxa de alertas** > 30 % das decisões: WARN (afoga os analistas).
- **Fila de revisão**: alerta pendente há mais de 24 h: WARN.

### Como roda

| Onde | Comando | Quando |
|---|---|---|
| CI (todo push) | `pix evaluate-model --offline --min-auc 0.85` | AUC num conjunto rotulado sintético (normais + três padrões de fraude). Falha o build se uma mudança no modelo o fizer regredir. Não estima desempenho real. |
| Produção | `pix evaluate-model --every 900` | Calcula tudo a cada 15 min e publica os gauges `pix_model_*`; o Prometheus dispara os alertas `Modelo*`. |
| Sob demanda | `GET /model/evaluation?window_hours=24&label_days=7&baseline=synthetic` | O mesmo relatório, em JSON. |
| Pipeline | `pix evaluate-model --json --fail-on alert` | Código de saída 1 se o status for ALERT (para um job agendado ou um gate de promoção de modelo). |

Gauges publicados: `pix_model_score_psi`, `pix_model_feature_psi{feature}`,
`pix_model_alert_rate`, `pix_model_alert_precision`, `pix_model_labels`,
`pix_model_review_backlog`, `pix_model_oldest_pending_age` e `pix_model_health`
(0 OK, 1 WARN, 2 ALERT, −1 dados insuficientes). O alerta `ModeloAvaliacaoParada` dispara se o
avaliador parar de publicar.

### O que fazer quando dispara

1. `pix evaluate-model` para ver quais checks falharam e qual atributo mais mudou.
2. Drift sem queda de precisão: em geral, o tráfego mudou (sazonalidade, nova base de clientes).
   Atualize a referência ou retreine com `ai_decisions.features` recentes.
3. Precisão caindo: suba `AI_REVIEW_THRESHOLD` como paliativo e investigue com os analistas.
4. Pior caso: `AI_ENABLED=false` (kill switch). As regras duras continuam valendo.

## Próximos passos sugeridos

- Métricas do CDC (atraso do conector, área de archive logs, falha do job de limpeza): o Debezium
  expõe JMX, que o Collector lê com o receptor `jmx`.
- Dashboard no Grafana sobre o mesmo Prometheus.
- Exemplars (ligar um ponto do histograma de latência ao trace) quando o backend suportar.
- Rótulos de fraude não detectada (contestações) para estimar recall.
