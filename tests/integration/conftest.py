"""Infra dos testes de integração: Oracle e Kafka de verdade, em contêineres (testcontainers).

Os contêineres sobem UMA vez por sessão (o Oracle leva de 1 a 3 minutos no primeiro start);
cada teste limpa as tabelas e usa tópicos próprios, então a ordem dos testes não importa.

Rodar: `pytest -m integration` (precisa de Docker). Imagens: ORACLE_IMAGE e KAFKA_IMAGE.
"""

from __future__ import annotations

import dataclasses
import os
import socket
import uuid

import oracledb
import pytest

from pix.config import Settings

from .helpers import daytime_clock

ORACLE_IMAGE = os.getenv("ORACLE_IMAGE", "gvenzl/oracle-free:23-slim")
KAFKA_IMAGE = os.getenv("KAFKA_IMAGE", "apache/kafka:4.3.1")
APP_USER, APP_PASSWORD, SYS_PASSWORD = "pix", "pix_it_pwd", "sys_it_pwd"

# Tabelas com dados de teste, na ordem em que podem ser limpas (pix_keys referencia accounts).
_DATA_TABLES = ["processed_events", "ledger_entries", "notifications", "aml_flags", "ai_decisions",
                "payments", "pix_keys", "accounts"]


def _docker_or_skip() -> None:
    """Sem Docker: pula localmente, mas falha no CI (lá o teste PRECISA rodar)."""
    try:
        import docker

        docker.from_env().ping()
    except Exception as exc:  # noqa: BLE001
        if os.getenv("CI"):
            raise
        pytest.skip(f"Docker indisponível para os testes de integração: {exc}")


def _free_port() -> int:
    with socket.socket() as s:
        s.bind(("", 0))
        return s.getsockname()[1]




@pytest.fixture(scope="session")
def oracle():
    _docker_or_skip()
    from testcontainers.community.oracle import OracleDbContainer

    container = OracleDbContainer(ORACLE_IMAGE, oracle_password=SYS_PASSWORD,
                                  username=APP_USER, password=APP_PASSWORD)
    container.start()  # espera "DATABASE IS READY TO USE!"
    try:
        yield container
    finally:
        container.stop()


@pytest.fixture(scope="session")
def oracle_dsn(oracle) -> str:
    return f"{oracle.get_container_host_ip()}:{oracle.get_exposed_port(1521)}/FREEPDB1"


@pytest.fixture(scope="session")
def system_conn(oracle_dsn):
    """Conexão de administrador (SYSTEM) para preparar cenários que a aplicação não faz."""
    conn = oracledb.connect(user="system", password=SYS_PASSWORD, dsn=oracle_dsn)
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def kafka():
    """Kafka (KRaft) com a imagem oficial apache/kafka, a mesma do docker-compose.

    A porta do host é escolhida antes do start porque o broker precisa anunciá-la ao cliente.
    """
    _docker_or_skip()
    from testcontainers.core.container import DockerContainer
    from testcontainers.core.wait_strategies import LogMessageWaitStrategy

    port = _free_port()
    container = DockerContainer(KAFKA_IMAGE)
    host = container.get_container_host_ip()  # localhost, ou o host do DOCKER_HOST remoto
    container = (
        container
        .with_bind_ports(9092, port)
        .with_env("KAFKA_NODE_ID", "1")
        .with_env("KAFKA_PROCESS_ROLES", "broker,controller")
        .with_env("KAFKA_LISTENERS", "PLAINTEXT://:9092,CONTROLLER://:9093")
        .with_env("KAFKA_ADVERTISED_LISTENERS", f"PLAINTEXT://{host}:{port}")
        .with_env("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT")
        .with_env("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER")
        .with_env("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:9093")
        .with_env("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR", "1")
        .with_env("KAFKA_TRANSACTION_STATE_LOG_MIN_ISR", "1")
        .with_env("KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS", "0")
        .with_env("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")  # igual ao compose
        .waiting_for(LogMessageWaitStrategy("Kafka Server started").with_startup_timeout(120))
    )
    container.start()
    try:
        yield f"{host}:{port}"
    finally:
        container.stop()


@pytest.fixture(scope="session")
def base_settings(oracle_dsn) -> Settings:
    return Settings(backend="oracle", oracle_user=APP_USER, oracle_password=APP_PASSWORD,
                    oracle_dsn=oracle_dsn, db_call_timeout_ms=10_000, llm_summary_enabled=False)


@pytest.fixture(scope="session")
def oracle_repo(base_settings):
    from pix.repo_oracle import OracleRepo

    repo = OracleRepo(base_settings)
    repo.init_schema()  # o mesmo caminho do `pix init-db`
    yield repo
    repo.close()


@pytest.fixture()
def repo(oracle_repo):
    """Banco limpo e contas de demonstração com o saldo inicial, a cada teste."""
    with oracle_repo.pool.acquire() as conn, conn.cursor() as cur:
        for table in _DATA_TABLES:
            cur.execute(f"DELETE FROM {table}")
        cur.execute("TRUNCATE TABLE outbox")
        conn.commit()
    oracle_repo.seed_demo()
    return oracle_repo


@pytest.fixture()
def topics(kafka):
    """Par de tópicos (eventos, DLT) exclusivo do teste."""
    from confluent_kafka.admin import AdminClient, NewTopic

    suffix = uuid.uuid4().hex[:8]
    topic, dlt = f"pix.payments.it-{suffix}", f"pix.payments.dlt.it-{suffix}"
    admin = AdminClient({"bootstrap.servers": kafka})
    for future in admin.create_topics([NewTopic(topic, 3, 1), NewTopic(dlt, 1, 1)]).values():
        future.result(30)
    return topic, dlt


@pytest.fixture()
def settings(base_settings, kafka, topics) -> Settings:
    topic, dlt = topics
    return dataclasses.replace(base_settings, kafka_bootstrap=kafka, topic=topic, dlt_topic=dlt)




@pytest.fixture()
def api(repo, base_settings):
    """API de verdade sobre o Oracle (sem `with`: o lifespan fecharia o pool da sessão)."""
    from fastapi.testclient import TestClient

    from pix.api import create_app

    return TestClient(create_app(repo=repo, settings=base_settings, clock=daytime_clock()))
