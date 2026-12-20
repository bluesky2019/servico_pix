"""Limpeza do outbox por partição diária: procedure purge_outbox e o job PIX_PURGE_OUTBOX."""

from __future__ import annotations

import json
import uuid

import pytest

from .helpers import scalar

pytestmark = pytest.mark.integration


def _old_event(repo, days_ago: int, published: bool) -> None:
    """Evento com created_at no passado: o Oracle cria a partição daquele dia sozinho."""
    payload = json.dumps({"event_id": str(uuid.uuid4()), "type": "pix.payment.settled"})
    with repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.execute(
            """INSERT INTO outbox (event_id, event_type, aggregate_id, payload, created_at, published_at)
               VALUES (:e, 'pix.payment.settled', '1', :p, SYSTIMESTAMP - NUMTODSINTERVAL(:d, 'DAY'),
                       CASE WHEN :pub = 1 THEN SYSTIMESTAMP END)""",
            e=str(uuid.uuid4()), p=payload, d=days_ago, pub=1 if published else 0,
        )
        conn.commit()


def _partitions(repo) -> int:
    return scalar(repo, "SELECT COUNT(*) FROM user_tab_partitions WHERE table_name = 'OUTBOX'")


def _events_by_age(repo) -> list[int]:
    with repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.execute("SELECT TRUNC(SYSDATE) - TRUNC(CAST(created_at AS DATE)) FROM outbox ORDER BY 1")
        return [int(d) for (d,) in cur.fetchall()]


@pytest.fixture()
def clean_partitions(repo):
    """Começa só com a partição âncora, para contar partições sem interferência de outros testes."""
    repo.purge_outbox(0, only_published=False)  # outbox vazio (TRUNCATE): sobra só P_INICIAL ou hoje
    return repo


def test_polling_guarda_dia_com_evento_nao_publicado(clean_partitions):
    repo = clean_partitions
    _old_event(repo, 10, published=True)
    _old_event(repo, 5, published=False)  # o relay ainda não publicou: não pode sumir
    _old_event(repo, 1, published=True)   # dentro da retenção (2 dias)
    _old_event(repo, 0, published=True)

    assert repo.purge_outbox(2, only_published=True) == 1
    assert _events_by_age(repo) == [0, 1, 5]


def test_cdc_apaga_mesmo_sem_published_at(clean_partitions):
    """Em CDC o Debezium leu o redo log; published_at nunca é preenchido."""
    repo = clean_partitions
    _old_event(repo, 10, published=False)
    _old_event(repo, 5, published=False)
    _old_event(repo, 2, published=False)  # o dia terminou há menos de 2 dias completos: fica
    _old_event(repo, 0, published=False)

    assert repo.purge_outbox(2, only_published=False) == 2
    assert _events_by_age(repo) == [0, 2]


def test_particao_ancora_nunca_sai(clean_partitions):
    repo = clean_partitions
    _old_event(repo, 3, published=True)
    repo.purge_outbox(0, only_published=False)
    assert scalar(repo, """SELECT COUNT(*) FROM user_tab_partitions
                           WHERE table_name = 'OUTBOX' AND partition_name = 'P_INICIAL'""") == 1


def test_drop_partition_mantem_indices_utilizaveis(clean_partitions):
    repo = clean_partitions
    _old_event(repo, 9, published=True)
    _old_event(repo, 0, published=False)
    repo.purge_outbox(2, only_published=True)
    assert scalar(repo, """SELECT COUNT(*) FROM user_indexes WHERE table_name = 'OUTBOX'
                           AND status NOT IN ('VALID', 'N/A')""") == 0
    assert scalar(repo, """SELECT COUNT(*) FROM user_ind_partitions
                           WHERE index_name = 'IX_OUTBOX_PENDING' AND status <> 'USABLE'""") == 0
    assert len(repo.fetch_unpublished(10)) == 1  # a consulta do relay segue funcionando


def test_job_agendado_executa_a_limpeza(clean_partitions):
    """Roda o job de verdade (DBMS_SCHEDULER.RUN_JOB): pega erro no job_action gerado pelo init-db."""
    repo = clean_partitions
    _old_event(repo, 10, published=True)
    _old_event(repo, 0, published=True)
    before = _partitions(repo)
    with repo.pool.acquire() as conn, conn.cursor() as cur:
        cur.callproc("DBMS_SCHEDULER.RUN_JOB", ["PIX_PURGE_OUTBOX", True])
    assert _partitions(repo) == before - 1
    assert _events_by_age(repo) == [0]
