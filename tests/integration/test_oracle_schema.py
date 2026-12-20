"""init-db no Oracle de verdade: esquema reexecutável, outbox particionado e job de limpeza."""

from __future__ import annotations

import dataclasses

import oracledb
import pytest

from pix.repo_oracle import OracleRepo

from .helpers import scalar

pytestmark = pytest.mark.integration


def test_init_schema_pode_rodar_de_novo(oracle_repo):
    oracle_repo.init_schema()  # segunda vez: ORA-00955/ORA-32588 ignorados, job recriado
    assert scalar(oracle_repo, "SELECT COUNT(*) FROM user_tables WHERE table_name = 'PAYMENTS'") == 1


def test_outbox_e_particionado_por_dia_com_indice_local(oracle_repo):
    assert scalar(oracle_repo, """SELECT partitioning_type || '/' || interval FROM user_part_tables
                                  WHERE table_name = 'OUTBOX'""") == "RANGE/NUMTODSINTERVAL(1, 'DAY')"
    assert scalar(oracle_repo, """SELECT locality FROM user_part_indexes
                                  WHERE index_name = 'IX_OUTBOX_PENDING'""") == "LOCAL"


def test_outbox_tem_log_suplementar_para_o_debezium(oracle_repo):
    assert scalar(oracle_repo, """SELECT log_group_type FROM user_log_groups
                                  WHERE table_name = 'OUTBOX'""") == "ALL COLUMN LOGGING"


def test_job_de_limpeza_agendado_com_a_config(oracle_repo):
    with oracle_repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.execute("""SELECT enabled, job_action, repeat_interval FROM user_scheduler_jobs
                       WHERE job_name = 'PIX_PURGE_OUTBOX'""")
        enabled, action, interval = cur.fetchone()
    assert enabled == "TRUE"
    assert "purge_outbox(2, 1, n)" in action  # retenção padrão e modo polling
    assert interval == "FREQ=DAILY;BYHOUR=3;BYMINUTE=0"


def test_modo_cdc_e_job_desligado_refletem_no_init_db(oracle_repo):
    cdc = OracleRepo(dataclasses.replace(oracle_repo.settings, outbox_mode="cdc", outbox_retention_days=5))
    off = OracleRepo(dataclasses.replace(oracle_repo.settings, outbox_purge_job=False))
    try:
        cdc.init_schema()
        assert "purge_outbox(5, 0, n)" in scalar(
            cdc, "SELECT job_action FROM user_scheduler_jobs WHERE job_name = 'PIX_PURGE_OUTBOX'")
        off.init_schema()
        assert scalar(off, "SELECT COUNT(*) FROM user_scheduler_jobs WHERE job_name = 'PIX_PURGE_OUTBOX'") == 0
    finally:
        oracle_repo.init_schema()  # volta ao job padrão para os outros testes
        cdc.close()
        off.close()


@pytest.fixture()
def legacy_user(system_conn, oracle_repo):
    """Usuário com um outbox antigo, sem partição (como bancos criados antes do PR do particionamento)."""
    user, pwd = "pix_legacy", "pix_legacy_pwd"
    with system_conn.cursor() as cur:
        cur.execute(f'CREATE USER {user} IDENTIFIED BY "{pwd}" QUOTA UNLIMITED ON users')
        cur.execute(f"GRANT CREATE SESSION, RESOURCE, CREATE JOB TO {user}")
    try:
        with oracledb.connect(user=user, password=pwd, dsn=oracle_repo.settings.oracle_dsn) as conn:
            conn.cursor().execute("""CREATE TABLE outbox (
                seq NUMBER GENERATED ALWAYS AS IDENTITY PRIMARY KEY, event_id VARCHAR2(36) NOT NULL,
                event_type VARCHAR2(60) NOT NULL, aggregate_id VARCHAR2(40) NOT NULL,
                payload CLOB NOT NULL, created_at TIMESTAMP DEFAULT SYSTIMESTAMP NOT NULL,
                published_at TIMESTAMP)""")
        yield dataclasses.replace(oracle_repo.settings, oracle_user=user, oracle_password=pwd)
    finally:
        with system_conn.cursor() as cur:
            cur.execute(f"DROP USER {user} CASCADE")


def test_init_db_recusa_outbox_sem_particao(legacy_user):
    """Não converte sozinho com ALTER ... ONLINE: isso quebra a task do Debezium (ver README)."""
    repo = OracleRepo(legacy_user)
    try:
        with pytest.raises(RuntimeError, match="sem partição"):
            repo.init_schema()
        assert scalar(repo, "SELECT COUNT(*) FROM user_part_tables WHERE table_name = 'OUTBOX'") == 0
    finally:
        repo.close()
