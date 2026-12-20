-- Limpeza do outbox por partição diária. Executado inteiro pelo `pix init-db`.
-- Blocos PL/SQL terminam com uma linha contendo só "/".
--
-- purge_outbox apaga as partições cujos dias terminaram há mais de p_keep_days dias:
--   p_keep_days = 2, hoje dia 20 -> ficam as partições de 18, 19 e 20; somem as de 17 para trás.
-- p_only_published = 1 (modo polling): pula a partição que ainda tiver evento não publicado.
-- p_only_published = 0 (modo CDC): o Debezium lê o redo log, não a tabela, então pode apagar.
-- DROP PARTITION é DDL: não gera um DELETE por linha no redo log nem eventos para o Debezium.

CREATE OR REPLACE PROCEDURE purge_outbox (
  p_keep_days      IN  NUMBER,
  p_only_published IN  NUMBER,
  p_dropped        OUT NUMBER
) AS
  v_high    TIMESTAMP;
  v_limit   TIMESTAMP := CAST(TRUNC(SYSDATE) - p_keep_days AS TIMESTAMP);
  v_pending NUMBER;
  e_last_range EXCEPTION;  -- ORA-14758: a última partição da faixa fixa não pode sair
  PRAGMA EXCEPTION_INIT(e_last_range, -14758);
BEGIN
  p_dropped := 0;
  FOR p IN (SELECT partition_name, high_value FROM user_tab_partitions
            WHERE table_name = 'OUTBOX' AND partition_name <> 'P_INICIAL'  -- âncora fixa, sempre vazia
            ORDER BY partition_position) LOOP
    -- high_value é texto (LONG) do tipo "TIMESTAMP' 2026-12-20 00:00:00'".
    EXECUTE IMMEDIATE 'SELECT ' || p.high_value || ' FROM dual' INTO v_high;
    EXIT WHEN v_high > v_limit;  -- partições vêm em ordem: daqui em diante, todas ficam
    v_pending := 0;
    IF p_only_published = 1 THEN
      EXECUTE IMMEDIATE 'SELECT COUNT(*) FROM outbox PARTITION (' || DBMS_ASSERT.ENQUOTE_NAME(p.partition_name, FALSE)
                        || ') WHERE published_at IS NULL' INTO v_pending;
    END IF;
    IF v_pending = 0 THEN
      BEGIN
        EXECUTE IMMEDIATE 'ALTER TABLE outbox DROP PARTITION ' || DBMS_ASSERT.ENQUOTE_NAME(p.partition_name, FALSE)
                          || ' UPDATE GLOBAL INDEXES';
        p_dropped := p_dropped + 1;
      EXCEPTION
        WHEN e_last_range THEN NULL;
      END;
    END IF;
  END LOOP;
END purge_outbox;
/
