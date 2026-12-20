"""Modo CDC: o Debezium publica o outbox. Aqui se testa o que não precisa de Docker."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
from conftest import pix_body

from pix.__main__ import main
from pix.config import Settings

ROOT = Path(__file__).resolve().parents[1]
CONNECTOR = json.loads((ROOT / "docker/debezium/pix-outbox-connector.json").read_text(encoding="utf-8"))["config"]


def _outbox_columns() -> set[str]:
    ddl = (ROOT / "src/pix/sql/schema.sql").read_text(encoding="utf-8")
    body = re.search(r"CREATE TABLE outbox \((.*?)\n\)", ddl, re.S).group(1)
    return {line.split()[0].upper() for line in body.strip().splitlines() if not line.strip().startswith("CONSTRAINT")}


def test_conector_aponta_para_colunas_reais_do_outbox():
    cols = _outbox_columns()
    for field in ("event.id", "event.key", "event.payload"):
        assert CONNECTOR[f"transforms.outbox.table.field.{field}"] in cols
    assert CONNECTOR["transforms.outbox.route.by.field"] in cols
    for placement in CONNECTOR["transforms.outbox.table.fields.additional.placement"].split(","):
        assert placement.split(":")[0] in cols


def test_conector_publica_no_mesmo_topico_e_chave_do_relay():
    # Mesmo tópico, mesma chave (pagador) e mesmos headers que o relay por polling.
    assert CONNECTOR["transforms.outbox.route.topic.replacement"] == Settings().topic
    assert CONNECTOR["transforms.outbox.table.field.event.key"] == "AGGREGATE_ID"
    # Bytes do payload (Avro com id do esquema) passam intactos, iguais aos do relay.
    assert CONNECTOR["value.converter"] == "io.debezium.converters.BinaryDataConverter"
    assert CONNECTOR["binary.handling.mode"] == "bytes"
    # Heartbeats do Debezium não são bytes: precisam de um conversor delegado.
    assert CONNECTOR["value.converter.delegate.converter.type"].endswith("JsonConverter")
    assert CONNECTOR["table.include.list"] == "PIX.OUTBOX"


def test_conector_ignora_delete_da_limpeza_do_outbox():
    assert "d" in CONNECTOR["skipped.operations"].split(",")
    assert CONNECTOR["tombstones.on.delete"] == "false"


def test_senha_do_debezium_nao_fica_no_json():
    assert CONNECTOR["database.password"].startswith("${env:")


def test_relay_recusa_rodar_no_modo_cdc(monkeypatch):
    monkeypatch.setenv("PIX_OUTBOX_MODE", "cdc")
    with pytest.raises(SystemExit, match="Debezium"):
        main(["relay"])


def test_modo_de_outbox_invalido(monkeypatch):
    monkeypatch.setenv("PIX_OUTBOX_MODE", "kafka")
    with pytest.raises(ValueError):
        Settings.from_env()


def _age(repo, seq: int, days: int) -> None:
    from datetime import datetime, timedelta, timezone

    for r in repo.outbox:
        if r["seq"] == seq:
            r["created_at"] = datetime.now(timezone.utc) - timedelta(days=days)


def test_purge_no_polling_preserva_dia_com_evento_nao_publicado(client, repo, bus):
    from pix.relay import relay_once

    client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "a"})
    client.post("/pix", json=pix_body(amount="5.00"), headers={"Idempotency-Key": "b"})
    _age(repo, 1, 10)
    _age(repo, 2, 5)
    repo.mark_published([1])
    assert repo.purge_outbox(2, only_published=True) == 1  # só o dia 100% publicado sai
    assert [r["seq"] for r in repo.outbox] == [2]
    assert relay_once(repo, bus, "pix.payments") == 1  # o pendente ainda sai


def test_purge_no_cdc_apaga_dias_antigos_e_mantem_a_janela(client, repo):
    client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "a"})
    client.post("/pix", json=pix_body(amount="5.00"), headers={"Idempotency-Key": "b"})
    _age(repo, 1, 3)  # fora da janela de 2 dias
    _age(repo, 2, 2)  # dia que terminou há menos de 2 dias: fica
    assert repo.purge_outbox(2, only_published=False) == 1
    assert [r["seq"] for r in repo.outbox] == [2]
    assert repo.purge_outbox(0, only_published=False) == 1


def test_retencao_negativa_e_recusada(monkeypatch):
    monkeypatch.setenv("PIX_OUTBOX_RETENTION_DAYS", "-1")
    with pytest.raises(ValueError):
        Settings.from_env()


def test_schema_cria_outbox_particionado_por_dia():
    ddl = (ROOT / "src/pix/sql/schema.sql").read_text(encoding="utf-8")
    assert "INTERVAL (NUMTODSINTERVAL(1, 'DAY'))" in ddl
    assert "ix_outbox_pending ON outbox (published_at, seq) LOCAL" in ddl


def test_blocos_plsql_da_limpeza():
    from pix.repo_oracle import _plsql_blocks

    blocks = _plsql_blocks("sql/outbox_purge.sql")
    assert len(blocks) == 1
    assert blocks[0].startswith("CREATE OR REPLACE PROCEDURE purge_outbox")
    assert blocks[0].rstrip().endswith("END purge_outbox;")
