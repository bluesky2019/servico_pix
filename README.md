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
  DB -. outbox .-> R[Relay por polling<br/>ou Debezium CDC]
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

- **Outbox transacional.** Saldo, pagamento e evento são gravados na *mesma* transação Oracle. Não existe "debitou mas não avisou" nem "avisou mas não debitou". Quem publica depois (at-least-once) é o relay por polling ou, com volume maior, o Debezium lendo o redo log (veja [Outbox via Debezium](#outbox-via-debezium-cdc)).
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
| CDC (opcional) | Debezium 3.8.0.Final, conector Oracle (LogMiner) | Imagem própria: `apache/kafka` + plugin do Maven Central (já traz o `ojdbc11`), conferido por SHA-1 |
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
pytest -q               # 32 testes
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

### Outbox via Debezium (CDC)

O relay por polling consulta a tabela `outbox` a cada 0,3 s e faz um `UPDATE` por evento publicado. Isso é simples e basta para a demo, mas com volume alto vira carga extra no Oracle e exige cuidado para rodar mais de uma instância. No modo CDC, o **Debezium lê o redo log** (LogMiner) e publica cada `INSERT` do outbox no Kafka. A aplicação não muda: o evento continua nascendo na mesma transação do débito.

```mermaid
flowchart LR
  API[FastAPI] -->|1 transação: pagamento + saldos + INSERT outbox| DB[(Oracle)]
  DB -->|redo log / LogMiner| DBZ[Kafka Connect + Debezium<br/>Outbox Event Router]
  DBZ -->|chave = pagador, headers event_id/event_type| K{{Kafka: pix.payments}}
  K --> C[ledger · notifications · aml · fraud]
```

O que o conector ([`docker/debezium/pix-outbox-connector.json`](docker/debezium/pix-outbox-connector.json)) garante:

- **Mesmo contrato do relay.** Tópico `pix.payments`, chave `aggregate_id` (o pagador, que mantém os eventos de um pagador na mesma partição), headers `event_id` e `event_type`, e o `payload` JSON sem alteração (`StringConverter`). Os consumidores não mudam.
- **Ordem de commit.** O redo log segue a ordem em que as transações foram confirmadas, então some a ressalva de "evento posterior passar na frente" que o relay tem quando uma entrega falha.
- **Só `INSERT` vira evento.** `skipped.operations=u,d,t`: a limpeza do outbox (`DELETE`) não publica nada.
- **Sem snapshot** (`snapshot.mode=no_data`): só eventos criados depois que o conector sobe. Veja a migração abaixo.
- **Senha fora da configuração:** `${env:DBZ_PASSWORD}`, lida pelo worker via `EnvVarConfigProvider`.

**Como subir (banco novo):**

```bash
export ORACLE_CDC=true PIX_OUTBOX_MODE=cdc
docker compose --profile cdc up -d --build   # Oracle em ARCHIVELOG + Kafka + Connect + registro do conector
curl -s localhost:8083/connectors/pix-outbox/status    # connector e task em RUNNING

python -m pix init-db
python -m pix api
python -m pix consumer --group ledger         # e os outros grupos, como na opção B
python -m pix simulate
# NÃO rode `pix relay`: no modo cdc ele se recusa a subir, para não duplicar eventos.
```

`ORACLE_CDC=true` faz o script [`docker/oracle/init/01_cdc_prepare.sh`](docker/oracle/init/01_cdc_prepare.sh) rodar no **primeiro** start do Oracle: liga `ARCHIVELOG`, o log suplementar mínimo e cria o usuário comum `C##DBZUSER` com os privilégios de LogMiner da documentação do Debezium. O `init-db` liga o log suplementar de todas as colunas na tabela `outbox`. Se o volume do Oracle já existia, rode o script à mão:

```bash
docker exec -e ORACLE_CDC=true pix-oracle /container-entrypoint-initdb.d/01_cdc_prepare.sh
```

**Migrar do polling para o CDC sem perder evento:**

1. Suba o conector (passos acima) com o relay ainda rodando. Eventos novos podem sair duas vezes nessa janela; os consumidores são idempotentes por `event_id`.
2. Espere `outbox_pending` (painel ou `GET /stats`) chegar a 0 e pare o relay.
3. Reinicie a API e os consumidores com `PIX_OUTBOX_MODE=cdc`.

**Limpeza do outbox.** Em CDC, `published_at` não é mais preenchido (o painel mostra "CDC" no lugar dos pendentes) e a tabela só cresce. Agende `python -m pix purge-outbox` (padrão: apaga eventos com mais de `PIX_OUTBOX_RETENTION_HOURS=24` horas). No modo polling o mesmo comando apaga só os já publicados.

**Para acompanhar em produção:** o atraso do conector (métrica JMX `MilliSecondsBehindSource`), o espaço da área de archive logs (o Oracle para se ela encher) e o estado em `GET /connectors/pix-outbox/status`. O Debezium entrega pelo-menos-uma-vez: depois de uma queda do Connect, alguns eventos podem sair de novo, e a idempotência dos consumidores cobre isso.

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
  relay.py          outbox -> Kafka (polling; no modo CDC quem publica é o Debezium)
  kafka_io.py       produtor/consumidor confluent-kafka + barramento em processo
  consumers.py      ledger, notificações, PLD, fraude (idempotentes, retry, DLT)
  ai/               features, modelo, política determinística, resumo
  sql/schema.sql    DDL Oracle
  static/index.html painel
docker/
  debezium/         imagem do Kafka Connect + Debezium e o conector do outbox
  oracle/init/      preparo do Oracle para CDC (ARCHIVELOG, usuário do LogMiner)
tests/              32 testes (API, outbox/consumidores, IA/política, CDC)
docs/               diagrama e pesquisa
```

## O que foi verificado (e o que não foi)

**Verificado** no desenvolvimento: os 24 testes e o `pix demo` passam; a API sobe e responde (backend em memória); o código compila; `python-oracledb` 26.2, `confluent-kafka` 2.16, FastAPI e scikit-learn instalam e importam.

**Modo CDC executado com Docker** (dez/2026): `gvenzl/oracle-free:23-slim` com o script de preparo, `apache/kafka` 4.3.1, Debezium 3.8.0.Final. O `init-db`, a API, os quatro consumidores e o `pix simulate` rodaram contra Oracle e Kafka reais: 12 pagamentos geraram 12 mensagens em `pix.payments` com chave e headers corretos, nenhuma na DLT, cerca de 3 s do commit ao lançamento no ledger; depois de reiniciar o Connect, um novo Pix saiu uma vez só; o `purge-outbox` não gerou mensagens. A imagem do Connect foi montada com o mesmo plugin do Dockerfile, mas o download dentro do `docker build` não foi exercitado (rede restrita), só o SHA-1.

**Ainda NÃO executado contra infraestrutura real** (o ambiente de desenvolvimento não tinha Docker): o `docker-compose.yml` (tags, healthchecks e listeners), o `repo_oracle.py` e o `schema.sql` num Oracle de verdade, e o fluxo com um broker Kafka real. Antes de confiar, rode a opção B e corrija o que aparecer. Pontos que merecem atenção:

- a tag `apache/kafka:4.4.0` e o healthcheck do broker;
- o healthcheck e o tempo de primeiro start do Oracle (memória sugerida: 3 GB livres);
- o relay usa **uma instância** (com várias, é preciso um cursor com `FOR UPDATE SKIP LOCKED`, porque `FETCH FIRST` não combina com `FOR UPDATE` na mesma consulta);
- eventos de um mesmo pagador são serializados pelo lock da conta; se a entrega de um evento falhar e outro posterior passar, a ordem por pagador pode inverter no Kafka (os consumidores atuais toleram isso; um consumidor que dependa de ordem estrita precisa de tratamento extra);
- o score do IsolationForest é treinado em dados **sintéticos** e **não é calibrado**: serve para ordenar casos, não para decidir.

## Próximos passos sugeridos

- Com o CDC no lugar: decidir se o relay por polling sai de vez e mover a limpeza do outbox para um job agendado (ou particionar a tabela por dia).
- Schema Registry (Avro/Protobuf) e versionamento de eventos.
- Testes de integração com `testcontainers` (Oracle + Kafka).
- Métricas, tracing (OpenTelemetry) e avaliação contínua do modelo.

## Licença

Este projeto está licenciado sob a licença [MIT](LICENSE).
