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
    body = re.search(r"CREATE TABLE outbox \((.*?)\n\);", ddl, re.S).group(1)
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
    assert CONNECTOR["value.converter"].endswith("StringConverter")  # payload chega intacto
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


def test_purge_no_polling_preserva_evento_nao_publicado(client, repo, bus):
    from pix.relay import relay_once

    client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "a"})
    client.post("/pix", json=pix_body(amount="5.00"), headers={"Idempotency-Key": "b"})
    repo.mark_published([1])
    assert repo.purge_outbox(0, only_published=True) == 1
    assert repo.pending_outbox() == 1
    assert relay_once(repo, bus, "pix.payments") == 1  # o pendente ainda sai


def test_purge_no_cdc_apaga_eventos_antigos(client, repo):
    client.post("/pix", json=pix_body(), headers={"Idempotency-Key": "a"})
    assert repo.purge_outbox(24, only_published=False) == 0  # recente: fica
    assert repo.purge_outbox(0, only_published=False) == 1
    assert repo.outbox == []
