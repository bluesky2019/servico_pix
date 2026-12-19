# servico_pix

Projeto de engenharia de dados que **simula um fluxo Pix** e mostra, no mesmo código, quando usar cada um dos três caminhos de comunicação entre serviços:

| Caminho | Tecnologia | Para quê |
|---|---|---|
| **Chamada direta (síncrona)** | FastAPI + Oracle | O cliente espera a resposta: valida chave, trava contas, debita, credita |
| **Kafka (assíncrono)** | Outbox transacional + Apache Kafka | O fato "Pix realizado" vira extrato, notificação, PLD e antifraude, cada um no seu ritmo |
| **IA (probabilístico)** | scikit-learn offline + resumo opcional por LLM | Pontua risco e resume o caso, mas **só propõe**: quem decide é uma política determinística e, depois, uma pessoa |

![Os três caminhos](docs/diagrama-pix.svg)

> **Simulação educacional.** Dados 100% sintéticos, sem ligação com o Banco Central, o SPI, o DICT ou qualquer instituição real. Os limites e regras (noturno, valor alto, PLD) são **parâmetros ilustrativos**, não implementam nem certificam conformidade com norma alguma. Não é aconselhamento jurídico nem financeiro.

## Arquitetura

```mermaid
flowchart LR
  C[Cliente] -->|POST /pix + Idempotency-Key| API[FastAPI]
  API -->|1 transação| DB[(Oracle 26ai Free)]
  DB -. outbox .-> R[Relay]
  R -->|acks=all, idempotente| K{{Kafka: pix.payments}}
  K --> L[ledger]
  K --> N[notifications]
  K --> A[aml / PLD]
  K --> F[fraud: IA]
  F -->|score| P[Política determinística]
  P -->|abre alerta| H[Revisão humana]
  K -. falhou 3x .-> D[pix.payments.dlt]
```

**Decisões de projeto (e por quê):**

- **Outbox transacional.** Saldo, pagamento e evento são gravados na *mesma* transação Oracle. Não existe "debitou mas não avisou" nem "avisou mas não debitou". Um relay publica depois (at-least-once).
- **Idempotência em todo lugar.** `Idempotency-Key` + hash do corpo na API (mesma chave com corpo diferente → 422); `processed_events (consumidor, event_id)` nos consumidores, gravado na mesma transação do efeito. Entrega duplicada do Kafka não duplica lançamento.
- **Sem deadlock em transferências cruzadas.** As duas contas são travadas com `SELECT ... ORDER BY id FOR UPDATE`.
- **Dinheiro em `NUMBER(15,2)` / `Decimal`**, nunca float.
- **A IA nunca bloqueia nada.** A política (`ai/policy.py`) só tem duas ações: `NONE` e `OPEN_ALERT`. Regras duras (valor alto, rajada) valem mesmo com o **kill switch** (`AI_ENABLED=false`).
- **Auditoria completa.** Toda decisão grava score, versão do modelo, versão da política, motivos e, se houve LLM, o SHA-256 do prompt (`ai_decisions`).
- **Sem injeção de prompt.** O evento não carrega a descrição livre do pagador, e o prompt do LLM recebe só atributos numéricos e códigos de regra. Falha do LLM → resumo por template.
- **Problemas HTTP em `application/problem+json`** (RFC 9457) e `X-Correlation-Id` em toda a cadeia.

## Versões escolhidas

| Componente | Escolha | Observação |
|---|---|---|
| Banco | **Oracle AI Database 26ai Free** | Imagem `gvenzl/oracle-free:23-slim` (a numeração interna/tag ainda é 23.x). Serviço `FREEPDB1`, porta 1521. Limites do Free: 2 CPUs, 2 GB de RAM, 12 GB de dados |
| Driver Oracle | `python-oracledb` 26.2 (modo *thin*) | Não precisa de Oracle Client |
| Mensageria | Apache Kafka (KRaft, sem ZooKeeper) | A pesquisa indicou a 4.4.0; o compose usa `apache/kafka:latest` por padrão (a tag `4.4.0` não foi confirmada) |
| Cliente Kafka | `confluent-kafka` 2.16 | Produtor idempotente, commit manual |
| API | FastAPI + Pydantic v2 | |
| IA | scikit-learn (IsolationForest, dados sintéticos) + SDK `anthropic` opcional | Modelo do LLM via `ANTHROPIC_MODEL` |
| Python | 3.10+ | |

A pesquisa completa, com fontes e a lista do que **não** foi verificado, está em [`docs/pesquisa-stack.md`](docs/pesquisa-stack.md).

## Como rodar

### A) Demo rápida, sem Docker

```bash
python -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"
python -m pix demo      # roda os 3 ramos em um processo (memória + barramento em processo)
pytest -q               # 24 testes
```

### B) Completo: Oracle + Kafka + API + painel

```bash
cp .env.example .env            # ajuste se quiser; depois: export $(grep -v '^#' .env | xargs)
docker compose up -d            # Oracle 26ai Free + Kafka; aguarde o healthcheck do Oracle (1º start é lento)
pip install -e ".[ai]"          # scikit-learn para o modelo (opcional: sem ele, usa heurística)

python -m pix init-db           # cria o esquema e carrega contas/chaves de demonstração

# um terminal para cada processo:
python -m pix api               # http://127.0.0.1:8000  (painel em /, docs em /docs)
python -m pix relay             # outbox -> Kafka
python -m pix consumer --group ledger
python -m pix consumer --group notifications
python -m pix consumer --group aml
python -m pix consumer --group fraud

python -m pix simulate          # dispara cenários: comum, reenvio, saldo insuficiente, valor alto, rajada
```

Abra o painel em `http://127.0.0.1:8000` para ver os três caminhos, os pagamentos e os alertas (com botões de revisão humana).

Exemplo manual:

```bash
curl -X POST http://127.0.0.1:8000/pix \
  -H "Idempotency-Key: $(uuidgen)" -H "Content-Type: application/json" \
  -d '{"payer_account_id":1,"payee_key":"bruno@exemplo.com","amount":"120.00"}'
```

Contas de demonstração: `1` Ana (`ana@exemplo.com`), `2` Bruno, `3` Carla, `4` Diego (saldo baixo), `5` Empresa Exemplo (CNPJ `11222333000144`).

### Resumo por LLM (opcional)

```bash
pip install -e ".[llm]"
export ANTHROPIC_API_KEY=...  LLM_SUMMARY_ENABLED=true
```

O LLM só redige o resumo para o analista. Sem chave ou com falha, o resumo vem de um template.

## Estrutura

```
src/pix/
  api.py            ramo síncrono (HTTP) + painel + revisão de alertas
  service.py        regras do ramo síncrono (limite noturno, validações)
  repo_oracle.py    persistência Oracle (transação única, outbox, idempotência)
  repo_memory.py    mesma semântica em memória (testes e demo)
  relay.py          outbox -> Kafka
  kafka_io.py       produtor/consumidor confluent-kafka + barramento em processo
  consumers.py      ledger, notificações, PLD, fraude (idempotentes, retry, DLT)
  ai/               features, modelo, política determinística, resumo
  sql/schema.sql    DDL Oracle
  static/index.html painel
tests/              24 testes (API, outbox/consumidores, IA/política)
docs/               diagrama e pesquisa
```

## O que foi verificado (e o que não foi)

**Verificado** no desenvolvimento: os 24 testes e o `pix demo` passam; a API sobe e responde (backend em memória); o código compila; `python-oracledb` 26.2, `confluent-kafka` 2.16, FastAPI e scikit-learn instalam e importam.

**Ainda NÃO executado contra infraestrutura real** (o ambiente de desenvolvimento não tinha Docker): o `docker-compose.yml` (tags, healthchecks e listeners), o `repo_oracle.py` e o `schema.sql` num Oracle de verdade, e o fluxo com um broker Kafka real. Antes de confiar, rode a opção B e corrija o que aparecer. Pontos que merecem atenção:

- a tag `apache/kafka:4.4.0` e o healthcheck do broker;
- o healthcheck e o tempo de primeiro start do Oracle (memória sugerida: 3 GB livres);
- o relay usa **uma instância** (com várias, é preciso um cursor com `FOR UPDATE SKIP LOCKED`, porque `FETCH FIRST` não combina com `FOR UPDATE` na mesma consulta);
- eventos de um mesmo pagador são serializados pelo lock da conta; se a entrega de um evento falhar e outro posterior passar, a ordem por pagador pode inverter no Kafka (os consumidores atuais toleram isso; um consumidor que dependa de ordem estrita precisa de tratamento extra);
- o score do IsolationForest é treinado em dados **sintéticos** e **não é calibrado**: serve para ordenar casos, não para decidir.

## Próximos passos sugeridos

- Debezium (CDC) em vez do relay por polling, se o volume crescer.
- Schema Registry (Avro/Protobuf) e versionamento de eventos.
- Testes de integração com `testcontainers` (Oracle + Kafka).
- Métricas, tracing (OpenTelemetry) e avaliação contínua do modelo.

## Licença

Este projeto está licenciado sob a licença [MIT](LICENSE).
