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
pytest -q               # 35 testes rápidos (memória, sem Docker)
```

### Testes de integração (Oracle + Kafka em contêineres)

Rodam o código contra um Oracle 26ai Free e um Kafka (KRaft) de verdade, que o
[`testcontainers`](https://testcontainers-python.readthedocs.io/) sobe e derruba sozinho. Precisa de Docker.

```bash
pip install -e ".[integration]"
pytest -m integration -v    # 22 testes; ~30 s com as imagens já baixadas
```

O `pytest` sem `-m` continua rodando só os testes rápidos. No CI, o job `integration` roda estes testes
em todo push e PR. Imagens: `ORACLE_IMAGE` (padrão `gvenzl/oracle-free:23-slim`) e `KAFKA_IMAGE`
(padrão `apache/kafka:4.3.1`). Sem Docker, os testes são pulados na máquina local e falham no CI.

| Arquivo | O que cobre |
|---|---|
| `test_oracle_schema.py` | `init-db` reexecutável; outbox particionado por dia com índice `LOCAL` e log suplementar; job `PIX_PURGE_OUTBOX` com a retenção e o modo certos; recusa de um outbox antigo sem partição |
| `test_oracle_payments.py` | transação única (pagamento + saldos + outbox) pela API; saldo insuficiente; repetição e conflito de `Idempotency-Key`; 20 Pix simultâneos sem saldo negativo (`FOR UPDATE`); transferências cruzadas sem deadlock |
| `test_outbox_purge.py` | `purge_outbox` nos modos polling e CDC; a partição âncora nunca sai; índices utilizáveis depois do `DROP PARTITION`; o job agendado executado de verdade |
| `test_kafka_flow.py` | relay publicando no Kafka com chave e headers; ordem por pagador; os 4 consumidores gravando no Oracle; reentrega sem efeito em dobro; mensagem malformada na DLT |

Cada teste começa com as tabelas limpas e usa tópicos próprios; os contêineres sobem uma vez por sessão.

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

**Limpeza do outbox: uma partição por dia + job no próprio Oracle.** A tabela `outbox` é particionada por dia (`INTERVAL`): o Oracle cria a partição do dia sozinho no primeiro `INSERT`. Todo dia às 3h, o job `PIX_PURGE_OUTBOX` (`DBMS_SCHEDULER`, criado pelo `init-db`) chama a procedure [`purge_outbox`](src/pix/sql/outbox_purge.sql), que faz `DROP PARTITION` dos dias que terminaram há mais de `PIX_OUTBOX_RETENTION_DAYS` dias (padrão 2: no dia 20 ficam 18, 19 e 20).

- **Por que partição e não `DELETE`:** apagar um dia inteiro custa o mesmo com mil ou com dez milhões de eventos. Um `DELETE` em lote gera uma entrada de redo por linha, que enche a área de archive logs e que o LogMiner precisa ler (e descartar) mesmo com `skipped.operations`. `DROP PARTITION` é uma operação de DDL, sem linha a linha.
- **Por que o job fica no Oracle:** não depende de cron, Airflow ou de um processo Python estar de pé, e o histórico fica em `USER_SCHEDULER_JOB_RUN_DETAILS`.
- **Modo polling:** o job pula o dia que ainda tiver evento não publicado. **Modo CDC:** apaga direto, porque o Debezium lê o redo log, não a tabela.
- `python -m pix purge-outbox [--retention-days N]` roda a mesma procedure na hora (para testar ou se o job estiver desligado com `PIX_OUTBOX_PURGE_JOB=false`). Rode `init-db` de novo depois de mudar `PIX_OUTBOX_MODE` ou a retenção: ele recria o job com os valores atuais.
- Em CDC, `published_at` não é preenchido (o painel mostra "CDC" no lugar dos pendentes).

**Migrar um outbox sem partição.** Bancos criados antes desta versão têm o `outbox` sem partição, e o `init-db` para com uma mensagem em vez de converter sozinho. O motivo foi testado: `ALTER TABLE outbox MODIFY PARTITION BY ... ONLINE` copia as linhas, e o Debezium 3.8 não consegue ler essa cópia no redo log (com `online_catalog`, "unable to re-construct the SQL"; com `redo_log_catalog`, o parser não aceita o DDL). A task do conector falha e para. Em desenvolvimento, recrie o banco (`docker compose --profile cdc down -v`). Num banco que importa: pare a API, espere o conector (ou o relay) zerar o atraso, apague o conector, recrie a tabela com o DDL de `schema.sql`, rode `init-db` e registre o conector de novo (ele começa sem snapshot, então nada sai duplicado).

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
tests/              35 testes rápidos (API, outbox/consumidores, IA/política, CDC)
  integration/      22 testes com Oracle e Kafka reais (testcontainers)
docs/               diagrama e pesquisa
```

## O que foi verificado (e o que não foi)

**Verificado** no desenvolvimento: os 24 testes e o `pix demo` passam; a API sobe e responde (backend em memória); o código compila; `python-oracledb` 26.2, `confluent-kafka` 2.16, FastAPI e scikit-learn instalam e importam.

**Outbox particionado executado com Docker** (dez/2026), banco novo, Debezium 3.8 em `online_catalog`: o `CREATE TABLE` particionado passou pelo conector; 12 Pix viraram 12 mensagens; o job `PIX_PURGE_OUTBOX` apagou as partições de 3, 4 e 5 dias atrás e manteve as de 2 dias e de hoje, sem gerar mensagem e com o conector em `RUNNING`; um Pix depois da limpeza saiu normalmente; no modo polling, o `purge-outbox` pulou o dia com evento pendente e apagou depois que ele foi publicado; o `pix relay` publicou e marcou eventos na tabela particionada. A conversão `ONLINE` de uma tabela antiga derrubou a task do conector (veja "Migrar um outbox sem partição").

**Modo CDC executado com Docker** (dez/2026): `gvenzl/oracle-free:23-slim` com o script de preparo, `apache/kafka` 4.3.1, Debezium 3.8.0.Final. O `init-db`, a API, os quatro consumidores e o `pix simulate` rodaram contra Oracle e Kafka reais: 12 pagamentos geraram 12 mensagens em `pix.payments` com chave e headers corretos, nenhuma na DLT, cerca de 3 s do commit ao lançamento no ledger; depois de reiniciar o Connect, um novo Pix saiu uma vez só; o `purge-outbox` não gerou mensagens. A imagem do Connect foi montada com o mesmo plugin do Dockerfile, mas o download dentro do `docker build` não foi exercitado (rede restrita), só o SHA-1.

**Testes de integração** (dez/2026): os 22 testes de `tests/integration` passam, localmente com Docker e no job `integration` do CI, contra `gvenzl/oracle-free:23-slim` e `apache/kafka:4.3.1`. Para conferir que eles pegam regressões, três defeitos foram introduzidos de propósito (sem `FOR UPDATE` no débito, `purge_outbox` ignorando eventos pendentes, mensagem sem chave): cinco testes falharam, como esperado. O Kafka Connect com Debezium ainda não está nesses testes.

**Ainda NÃO executado contra infraestrutura real** (o ambiente de desenvolvimento não tinha Docker): o `docker-compose.yml` (tags, healthchecks e listeners), o `repo_oracle.py` e o `schema.sql` num Oracle de verdade, e o fluxo com um broker Kafka real. Antes de confiar, rode a opção B e corrija o que aparecer. Pontos que merecem atenção:

- a tag `apache/kafka:4.4.0` e o healthcheck do broker;
- o healthcheck e o tempo de primeiro start do Oracle (memória sugerida: 3 GB livres);
- o relay usa **uma instância** (com várias, é preciso um cursor com `FOR UPDATE SKIP LOCKED`, porque `FETCH FIRST` não combina com `FOR UPDATE` na mesma consulta);
- eventos de um mesmo pagador são serializados pelo lock da conta; se a entrega de um evento falhar e outro posterior passar, a ordem por pagador pode inverter no Kafka (os consumidores atuais toleram isso; um consumidor que dependa de ordem estrita precisa de tratamento extra);
- o score do IsolationForest é treinado em dados **sintéticos** e **não é calibrado**: serve para ordenar casos, não para decidir.

## Roadmap

**Decisão (dez/2026): o relay por polling fica, como reserva.** Com o CDC funcionando, ele não é mais o caminho recomendado para Oracle + Kafka, mas sai caro removê-lo e barato mantê-lo:

- é o que faz a `pix demo` e os testes rodarem sem Docker (o `relay_once` entrega os eventos no barramento em processo);
- é o plano B quando o banco não pode ter `ARCHIVELOG`/LogMiner (por exemplo, um Oracle gerenciado sem esses privilégios) ou quando o Connect estiver fora do ar por muito tempo;
- são cerca de 50 linhas, e o `pix relay` se recusa a subir com `PIX_OUTBOX_MODE=cdc`, então não há risco de publicar em dobro por engano.

Reavaliar se ninguém usar o modo polling fora da demo durante dois ciclos: aí ele vira só o barramento em processo.

| Quando | Item | Situação |
|---|---|---|
| Feito | Debezium (CDC) publicando o outbox | **Concluído** (PR #1) |
| Feito | Outbox particionado por dia + limpeza por job no Oracle; relay mantido como reserva | **Concluído** |
| Feito | Testes de integração com `testcontainers` (Oracle + Kafka) rodando no CI | **Concluído** |
| Próximo | Estender os testes de integração ao Kafka Connect + Debezium (modo CDC), para pegar regressões como a da conversão `ONLINE` | Não iniciado |
| Próximo | Schema Registry (Avro/Protobuf) e versionamento de eventos | Não iniciado |
| Próximo | Métricas e alertas do CDC: atraso do conector, área de archive logs, falha do job de limpeza | Não iniciado |
| Depois | Tracing (OpenTelemetry) ponta a ponta e avaliação contínua do modelo | Não iniciado |

**Riscos e dependências:** o Oracle slim baixa e sobe em poucos minutos no CI; o Connect com Debezium exige montar a imagem do `docker/debezium` e ligar o `ARCHIVELOG`, o que deixa esse teste bem mais lento (candidato a job separado ou noturno); o Schema Registry muda o contrato dos consumidores e deve vir depois dos testes de integração.

## Licença

Este projeto está licenciado sob a licença [MIT](LICENSE).
