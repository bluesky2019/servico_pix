-- Esquema Oracle (Oracle AI Database 26ai Free). Executado por `python -m pix init-db`.
-- Cada instrução termina com ';' em fim de linha. Reexecutar é seguro (ORA-00955 é ignorado).

CREATE TABLE accounts (
  id       NUMBER(12) PRIMARY KEY,
  holder   VARCHAR2(80) NOT NULL,
  balance  NUMBER(15,2) DEFAULT 0 NOT NULL,
  CONSTRAINT ck_accounts_balance CHECK (balance >= 0)
);

CREATE TABLE pix_keys (
  key_value  VARCHAR2(77) PRIMARY KEY,
  account_id NUMBER(12) NOT NULL REFERENCES accounts (id)
);

CREATE TABLE payments (
  end_to_end_id     VARCHAR2(32) PRIMARY KEY,
  idempotency_key   VARCHAR2(128) NOT NULL,
  body_hash         CHAR(64) NOT NULL,
  payer_account_id  NUMBER(12) NOT NULL,
  payee_account_id  NUMBER(12) NOT NULL,
  payee_key         VARCHAR2(77) NOT NULL,
  amount            NUMBER(15,2) NOT NULL,
  description       VARCHAR2(140),
  status            VARCHAR2(10) NOT NULL,
  reason            VARCHAR2(40),
  correlation_id    VARCHAR2(64),
  created_at        TIMESTAMP NOT NULL,
  settled_at        TIMESTAMP,
  CONSTRAINT ck_payments_amount CHECK (amount > 0),
  CONSTRAINT ck_payments_status CHECK (status IN ('PENDING', 'ACSC', 'RJCT')),
  CONSTRAINT uq_payments_idem UNIQUE (payer_account_id, idempotency_key)
);

CREATE INDEX ix_payments_payer_ts ON payments (payer_account_id, created_at);

-- Outbox transacional: o evento nasce na MESMA transação do débito/crédito.
-- Uma partição por dia (criada sozinha no primeiro INSERT do dia): a limpeza vira
-- DROP PARTITION, sem DELETE linha a linha (veja sql/outbox_purge.sql).
-- Tabelas antigas, sem partição, são convertidas pelo `pix init-db` (ALTER TABLE ... ONLINE).
CREATE TABLE outbox (
  seq          NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id     VARCHAR2(36) NOT NULL,
  event_type   VARCHAR2(60) NOT NULL,
  aggregate_id VARCHAR2(40) NOT NULL,
  payload      CLOB NOT NULL,
  created_at   TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
  published_at TIMESTAMP,
  trace_parent VARCHAR2(55),  -- W3C traceparent de quem gravou o evento (vira cabeçalho Kafka)
  CONSTRAINT ck_outbox_json CHECK (payload IS JSON)
)
PARTITION BY RANGE (created_at) INTERVAL (NUMTODSINTERVAL(1, 'DAY'))
  (PARTITION p_inicial VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00'));

CREATE INDEX ix_outbox_pending ON outbox (published_at, seq) LOCAL;

-- Bancos criados antes do tracing: acrescenta a coluna (ORA-01430 se já existe, ignorado).
-- Em modo CDC, pare o conector antes (veja docs/observabilidade.md).
ALTER TABLE outbox ADD (trace_parent VARCHAR2(55));

-- Para o Debezium (modo CDC): o redo log passa a trazer todas as colunas da linha do outbox.
-- Inofensivo no modo polling. Reexecutar dá ORA-32588, que é ignorado.
ALTER TABLE outbox ADD SUPPLEMENTAL LOG DATA (ALL) COLUMNS;

-- Consumidores idempotentes: (consumidor, evento) só é processado uma vez.
CREATE TABLE processed_events (
  consumer     VARCHAR2(30) NOT NULL,
  event_id     VARCHAR2(36) NOT NULL,
  processed_at TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
  CONSTRAINT pk_processed_events PRIMARY KEY (consumer, event_id)
);

CREATE TABLE ledger_entries (
  id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id      VARCHAR2(36) NOT NULL,
  end_to_end_id VARCHAR2(32) NOT NULL,
  account_id    NUMBER(12) NOT NULL,
  direction     VARCHAR2(6) NOT NULL,
  amount        NUMBER(15,2) NOT NULL,
  created_at    TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
  CONSTRAINT ck_ledger_direction CHECK (direction IN ('DEBIT', 'CREDIT'))
);

CREATE TABLE notifications (
  id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id      VARCHAR2(36) NOT NULL,
  end_to_end_id VARCHAR2(32) NOT NULL,
  account_id    NUMBER(12) NOT NULL,
  message       VARCHAR2(200) NOT NULL,
  created_at    TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
);

CREATE TABLE aml_flags (
  id            NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id      VARCHAR2(36) NOT NULL,
  end_to_end_id VARCHAR2(32) NOT NULL,
  rule_code     VARCHAR2(40) NOT NULL,
  detail        VARCHAR2(200),
  created_at    TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL
);

-- Trilha de auditoria de TODA decisão do ramo de IA (modelo + política).
CREATE TABLE ai_decisions (
  id             NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  event_id       VARCHAR2(36) NOT NULL,
  end_to_end_id  VARCHAR2(32) NOT NULL,
  risk_score     NUMBER(5,4),
  model_version  VARCHAR2(40) NOT NULL,
  policy_version VARCHAR2(40) NOT NULL,
  priority       VARCHAR2(10) NOT NULL,
  action         VARCHAR2(12) NOT NULL,
  reasons        CLOB,
  summary        VARCHAR2(1000),
  summary_source VARCHAR2(10),
  prompt_sha256  CHAR(64),
  review_status  VARCHAR2(20) NOT NULL,
  reviewed_by    VARCHAR2(80),
  reviewed_at    TIMESTAMP,
  features       CLOB,  -- atributos de entrada do modelo (auditoria e drift)
  created_at     TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
  CONSTRAINT uq_ai_decisions_event UNIQUE (event_id),
  CONSTRAINT ck_ai_reasons_json CHECK (reasons IS JSON),
  CONSTRAINT ck_ai_features_json CHECK (features IS JSON)
);

-- Bancos criados antes da avaliação contínua (ORA-01430 se já existe, ignorado).
ALTER TABLE ai_decisions ADD (features CLOB CONSTRAINT ck_ai_features_json CHECK (features IS JSON));

-- Janela de avaliação do modelo (`pix evaluate-model`) filtra por data.
CREATE INDEX ix_ai_decisions_created ON ai_decisions (created_at);
