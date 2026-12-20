# Eventos Pix: Avro, Schema Registry e versionamento

Este documento explica como os eventos de `pix.payments` são serializados, como o esquema é governado e como evoluir o contrato sem quebrar consumidores. O código está em [`src/pix/events.py`](../src/pix/events.py), [`src/pix/schema_compat.py`](../src/pix/schema_compat.py) e no esquema [`src/pix/schemas/pix.payments-value/v1.avsc`](../src/pix/schemas/pix.payments-value/v1.avsc).

## Por que um esquema

Até aqui o evento era um JSON montado no código. Nada impedia alguém de renomear `amount` ou trocar o tipo de um campo, e o primeiro a saber seria um consumidor caindo em produção (ou, pior, gravando lixo no ledger). Com Schema Registry:

- o contrato fica escrito num arquivo (`.avsc`), revisado em PR como código;
- o Registry **recusa** registrar uma versão que quebre a regra de compatibilidade do subject;
- cada mensagem carrega o id do esquema com que foi gravada, então um consumidor sabe exatamente como ler mensagens antigas e novas;
- o valor vai como `decimal(15,2)` binário, não como texto, e o instante como `timestamp-micros`.

## Decisões

| Decisão | Escolha | Por quê | Custo |
|---|---|---|---|
| Formato | **Avro** | Ecossistema Kafka/Debezium, sem geração de código em Python, regras de evolução bem definidas e checáveis (inclusive offline, com a biblioteca `avro`) | Mensagem binária: para ler à mão, use um consumidor com o Registry |
| Protobuf? | Não, por ora | Também serve. Pede `protoc` e classes geradas, e as regras de compatibilidade do Registry para Protobuf são menos intuitivas (números de campo, `oneof`) | Se surgir consumidor em Go/Java com Protobuf, o Registry aceita os dois formatos lado a lado |
| Registry | **Confluent Schema Registry** (`cp-schema-registry` 8.4) | Padrão de fato; o cliente Python (`confluent-kafka`) é o mesmo que já usamos | Licença Confluent Community (uso interno livre, não pode ser oferecido como SaaS). Alternativa Apache 2.0: Apicurio Registry com a API compatível (`/apis/ccompat/v7`), apontando `SCHEMA_REGISTRY_URL` para ela (não testado aqui) |
| Onde serializar | **Na gravação do outbox**, dentro da transação do pagamento | Relay e Debezium publicam os mesmos bytes; o Debezium não precisa conhecer o esquema (`BinaryDataConverter`); o relay nem fala com o Registry | A coluna `outbox.payload` vira `BLOB` (migração abaixo) |
| Subject | `pix.payments-value` (TopicNameStrategy) | Liquidado e rejeitado no mesmo esquema e no mesmo tópico: a ordem por pagador continua garantida pela partição | Um tipo novo de evento com campos muito diferentes pediria `oneof`/união ou outro tópico |
| Compatibilidade | **FULL_TRANSITIVE** | Produtor e consumidores podem ser atualizados em qualquer ordem, e reprocessar o tópico desde o começo funciona com qualquer versão do consumidor | Só se pode adicionar ou remover campo **com `default`**. Qualquer outra mudança é uma nova versão maior |
| Registro | `pix schemas register` antes do deploy; a aplicação **não** registra sozinha (`auto.register.schemas=false`) | Um esquema incompatível nunca entra pelo caminho de um pagamento, e quem registra é o pipeline, com revisão | Esquecer o registro derruba a API na subida (de propósito, ver "Falhas") |
| `type` e `status` | `string`, não `enum` | Em Avro, um símbolo novo de enum quebra leitores antigos (a menos que o enum tenha `default`) | A validação dos valores fica no código, não no esquema |

## Formato da mensagem

```
byte 0      0x00            magic byte (wire format da Confluent)
bytes 1-4   id do esquema   big-endian, como o Registry devolveu
resto       Avro binário    o registro PaymentEvent
```

Chave (`aggregate_id`, o pagador) e headers (`event_id`, `event_type`) não mudaram. Os consumidores recebem o mesmo `dict` de antes (`amount` como texto `"120.00"`, `occurred_at` ISO 8601), então os handlers de ledger, notificações, PLD e fraude não mudaram uma linha.

```mermaid
flowchart LR
  API[API: pagamento] -->|"encode(v1) usando id em cache"| OB[(outbox.payload BLOB)]
  REG[(Schema Registry)] -. id do esquema, na subida .-> API
  OB -->|bytes intactos| R[relay] --> K{{pix.payments}}
  OB -->|bytes intactos: BinaryDataConverter| D[Debezium] --> K
  K --> C[consumidor: lê o id, busca o esquema de escrita, resolve contra o seu esquema de leitura]
  REG -. esquema pelo id, uma vez .-> C
```

**Leitura dupla.** O consumidor olha o primeiro byte: `0x00` é Avro, `{` é o JSON antigo. Qualquer outra coisa vai para a DLT. É o que permite a migração em etapas (abaixo) e o que mantém legível um tópico que ainda tenha mensagens JSON.

**Esquema de escrita e de leitura.** O consumidor busca no Registry o esquema com que a mensagem foi gravada e lê com o esquema que ele próprio conhece (o `.avsc` do pacote). O Avro resolve a diferença: campo que o leitor não conhece é ignorado, campo que o escritor não mandou recebe o `default`. Os testes `test_consumidor_antigo_le_evento_novo` e `test_consumidor_novo_le_evento_antigo` mostram os dois casos.

## Como evoluir o esquema

**Mudança compatível** (adicionar campo opcional, remover campo que tinha `default`):

1. Copie o último arquivo para o próximo número: `v1.avsc` → `v2.avsc`. **Nunca edite um `vN.avsc` já publicado.**
2. Adicione o campo com `default` (por exemplo `{"name": "payer_ispb", "type": ["null", "string"], "default": null}`).
3. Ajuste `payment_event()` em `domain.py`. O teste `test_envelope_e_esquema_tem_os_mesmos_campos` falha se o evento e o esquema divergirem (o Avro descartaria em silêncio um campo a mais no dict).
4. `pytest` roda a checagem FULL_TRANSITIVE de todas as versões, sem Registry. `python -m pix schemas check --registry` pergunta também ao Registry de verdade.
5. No deploy: `python -m pix schemas register`, depois a aplicação. Consumidores podem ir antes ou depois.

**Mudança que quebra** (renomear, mudar tipo, tirar campo obrigatório, mudar o significado de um campo): é uma **versão maior**.

1. Novo tópico `pix.payments.v2`, com subject próprio (`pix.payments.v2-value`) e o campo `version` = 2 no envelope.
2. Produtor grava nos dois tópicos durante a transição (dois `INSERT` no outbox, um por tópico, na mesma transação), ou um processo traduz v1 → v2.
3. Consumidores migram um a um para o tópico novo; quando o último migrar, o produtor para de gravar v1.

O campo `version` do envelope é, portanto, a versão **maior** do contrato. As evoluções compatíveis aparecem só como versões no Registry (e como `vN.avsc` no repositório).

**Armadilha conhecida:** o Avro considera `bytes` e `string` promovíveis, então trocar `amount` (decimal em bytes) por `string` passa na checagem e quebra o significado. A checagem automática pega a maioria dos erros, não todos: mudanças no esquema continuam passando por revisão (há um teste que documenta esse caso).

## Falhas e o que acontece

| Situação | Comportamento |
|---|---|
| Registry fora na subida da API | A API não sobe (`warm_up` resolve o id do esquema na partida) |
| Esquema não registrado | A API não sobe. Rode `pix schemas register` |
| Registry cai com a API no ar | Nada: o id já está em cache no cliente, e o pagamento não fala com o Registry |
| Registry fora quando o consumidor vê um id novo | O consumidor **não** manda para a DLT: volta o offset, espera 2 s e tenta a mesma mensagem (`RegistryUnavailable`) |
| Id de esquema que o Registry não conhece (404) ou bytes corrompidos | DLT, como qualquer mensagem malformada |
| Relay | Não depende do Registry: publica os bytes que estão no outbox |
| Debezium | Também não: `BinaryDataConverter` passa os bytes. O conversor delegado (`JsonConverter`) só serve para os heartbeats |

## Migrar um banco existente para Avro

Bancos criados antes desta versão têm `outbox.payload` como `CLOB` com JSON. O `init-db` para com uma mensagem em vez de converter sozinho, pelo mesmo motivo da migração para partições: mudar o tipo da coluna exige recriar a tabela, e o Debezium precisa ser reconfigurado junto. Em desenvolvimento, `docker compose --profile cdc down -v`. Num banco que importa:

1. Suba o Schema Registry e rode `python -m pix schemas register`.
2. Pare a API e espere o relay (ou o conector) zerar o atraso: `outbox_pending` = 0, ou o `MilliSecondsBehindSource` do Debezium perto de 0.
3. No modo CDC, apague o conector (`curl -X DELETE localhost:8083/connectors/pix-outbox`).
4. `DROP TABLE outbox PURGE`, depois `python -m pix init-db` (recria com `BLOB`, partições e o job de limpeza).
5. No modo CDC, registre o conector com o JSON novo (`BinaryDataConverter`). Ele sobe sem snapshot, então nada sai duplicado.
6. Suba a API com `PIX_EVENT_FORMAT=json` se ainda houver consumidor na versão antiga (o JSON sai em bytes iguais aos de antes). Atualize os consumidores (eles leem os dois formatos) e só então troque para `PIX_EVENT_FORMAT=avro`.

A API fica parada entre os passos 2 e 5 (minutos). Sem parada, seria preciso adicionar uma coluna `BLOB` nova, gravar nas duas durante a transição e trocar o campo do conector; não fizemos isso porque o outbox é transitório (dois dias de retenção) e a janela curta resolve.

## O que ficou de fora

- **Validação semântica** (status só `ACSC`/`RJCT`, `reason` obrigatório quando rejeitado): pode virar regra de "data contract" no Registry (CEL), mas isso exige recursos que não testamos aqui.
- **Autenticação e TLS no Registry**: `SCHEMA_REGISTRY_BASIC_AUTH=usuario:senha` já é repassado ao cliente; TLS e ACLs ficam para o ambiente de verdade.
- **Esquema da DLT**: a DLT guarda os bytes originais, com o motivo nos headers. Ela não tem esquema próprio de propósito: precisa aceitar justamente o que não seguiu o esquema.
