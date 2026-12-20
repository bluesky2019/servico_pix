"""Eventos em Avro com Schema Registry: formato, leitura dupla, evolução e compatibilidade."""

from __future__ import annotations

import json
import struct
from decimal import Decimal

import pytest
from conftest import daytime_clock, pix_body

from pix.consumers import Context
from pix.domain import EVT_REJECTED, EVT_SETTLED, PixRequest
from pix.events import (
    AVRO,
    EventCodec,
    RegistryUnavailable,
    build_codec,
    current_schema,
    registry_client,
    schema_history,
    subject_for,
)
from pix.kafka_io import InProcessPublisher
from pix.relay import relay_once
from pix.repo_memory import MemoryRepo
from pix.schema_compat import check, check_history
from pix.service import PixService

SUBJECT = subject_for("pix.payments")
V1 = current_schema(SUBJECT)


def _pay(client, key="k1", **over):
    return client.post("/pix", json=pix_body(**over), headers={"Idempotency-Key": key})


def _evolve(fields_patch) -> str:
    """Esquema derivado da versão atual, com os campos de `data` alterados por `fields_patch`."""
    schema = json.loads(V1)
    data = next(f for f in schema["fields"] if f["name"] == "data")["type"]
    data["fields"] = fields_patch(data["fields"])
    return json.dumps(schema)


PAYER_ISPB = {"name": "payer_ispb", "type": ["null", "string"], "default": None}
V2_OPCIONAL = _evolve(lambda fs: fs + [PAYER_ISPB])


# ---- formato --------------------------------------------------------------------
def test_outbox_guarda_avro_no_wire_format_do_registry(client, repo):
    _pay(client)
    payload = repo.fetch_unpublished(1)[0].payload
    assert payload[0] == 0  # magic byte
    (schema_id,) = struct.unpack(">I", payload[1:5])
    latest = repo.codec.registry.get_latest_version(SUBJECT)
    assert latest.schema_id == schema_id
    assert json.loads(latest.schema.schema_str)["name"] == "PaymentEvent"


def test_avro_devolve_o_mesmo_envelope_que_o_json(client, repo, ctx):
    _pay(client, key="ok")
    _pay(client, key="rj", payer_account_id=4, payee_key="ana@exemplo.com", amount="5000.00")
    rows = repo.fetch_unpublished(10)
    events = [ctx.codec.decode(r.payload) for r in rows]
    assert [e["type"] for e in events] == [EVT_SETTLED, EVT_REJECTED]
    assert events[1]["data"]["reason"] == "INSUFFICIENT_FUNDS" and events[0]["data"]["reason"] is None
    for r, e in zip(rows, events):
        assert e["event_id"] == r.event_id
        assert e["data"]["amount"] in ("100.00", "5000.00")  # decimal exato, como no JSON
        assert e["occurred_at"].endswith("+00:00")
        # Mesmo dict que o formato JSON produziria para este evento.
        assert json.loads(EventCodec.json().encode(e)) == e


def test_envelope_e_esquema_tem_os_mesmos_campos(repo):
    """O Avro ignora em silêncio campo a mais no dict: um campo novo no evento sem versão nova do
    esquema simplesmente sumiria. Este teste obriga a passar pelo esquema."""
    from datetime import datetime, timezone

    from pix.domain import PaymentDraft, payment_event

    draft = PaymentDraft("E1", "k", "h", 1, 2, "x@y", Decimal("1.00"), "", "c", datetime.now(timezone.utc))
    _, envelope = payment_event(draft, "ACSC", None)
    schema = json.loads(V1)
    data = next(f for f in schema["fields"] if f["name"] == "data")["type"]
    assert set(envelope) == {f["name"] for f in schema["fields"]}
    assert set(envelope["data"]) == {f["name"] for f in data["fields"]}


# ---- migração JSON -> Avro (leitura dupla) ----------------------------------------
def test_consumidor_avro_le_eventos_json_antigos(settings):
    """Passo 1 da migração: produtor ainda em JSON, consumidores já na versão nova."""
    json_repo = MemoryRepo(EventCodec.json())
    json_repo.seed_demo()
    PixService(json_repo, settings, daytime_clock(settings)).pay(
        PixRequest(payer_account_id=1, payee_key="bruno@exemplo.com", amount=Decimal("10.00")), "k", "c")
    assert json_repo.fetch_unpublished(1)[0].payload.startswith(b"{")

    ctx = Context(json_repo, settings, codec=build_codec(settings))  # codec Avro, lê os dois
    assert ctx.codec.format == AVRO
    assert relay_once(json_repo, InProcessPublisher(ctx), "pix.payments") == 1
    assert len(json_repo.ledger) == 2


def test_formato_desconhecido_e_mensagem_vazia_sao_recusados(ctx):
    for bad in (b"\x07lixo", b"", None):
        with pytest.raises(ValueError):
            ctx.codec.decode(bad)


def test_id_de_esquema_desconhecido_vai_para_dlt(ctx):
    with pytest.raises(ValueError, match="desconhecido"):
        ctx.codec.decode(b"\x00" + struct.pack(">I", 987654) + b"\x02")


def test_registry_fora_do_ar_nao_e_erro_da_mensagem():
    """Rede fora não pode mandar a mensagem para a DLT: o consumidor tenta de novo."""
    offline = EventCodec(AVRO, "pix.payments", registry_client("http://127.0.0.1:9"))
    with pytest.raises(RegistryUnavailable):
        offline.decode(b"\x00" + struct.pack(">I", 1) + b"\x02")


def test_api_nao_sobe_se_o_esquema_nao_estiver_registrado():
    """auto.register desligado (produção): sem `pix schemas register`, falha na subida."""
    codec = EventCodec(AVRO, "pix.payments", registry_client("mock://vazio"), auto_register=False)
    with pytest.raises(Exception):
        codec.warm_up()


def test_avro_exige_registry():
    with pytest.raises(ValueError, match="SCHEMA_REGISTRY_URL"):
        EventCodec(AVRO, "pix.payments", None)


def test_formato_invalido_na_config(monkeypatch):
    from pix.config import Settings

    monkeypatch.setenv("PIX_EVENT_FORMAT", "protobuf")
    with pytest.raises(ValueError):
        Settings.from_env()


# ---- evolução de esquema ----------------------------------------------------------
def _codecs(name: str, writer: str, reader: str) -> tuple[EventCodec, EventCodec]:
    reg = registry_client(f"mock://{name}")
    return (EventCodec(AVRO, "pix.payments", reg, auto_register=True, schema=writer),
            EventCodec(AVRO, "pix.payments", reg, schema=reader))


def test_consumidor_antigo_le_evento_novo(client, repo, ctx):
    """Produtor já na v2 (campo novo opcional), consumidor ainda na v1: o campo é ignorado."""
    _pay(client)
    envelope = ctx.codec.decode(repo.fetch_unpublished(1)[0].payload)
    novo = {**envelope, "data": {**envelope["data"], "payer_ispb": "99999999"}}
    producer_v2, consumer_v1 = _codecs("evolucao-a", V2_OPCIONAL, V1)
    assert consumer_v1.decode(producer_v2.encode(novo)) == envelope


def test_consumidor_novo_le_evento_antigo(client, repo, ctx):
    """Consumidor já na v2, eventos antigos (v1) no tópico: o campo novo vem com o default."""
    _pay(client)
    envelope = ctx.codec.decode(repo.fetch_unpublished(1)[0].payload)
    producer_v1, consumer_v2 = _codecs("evolucao-b", V1, V2_OPCIONAL)
    assert consumer_v2.decode(producer_v1.encode(envelope))["data"]["payer_ispb"] is None


# ---- regras de compatibilidade (sem Registry, rodam no CI) ------------------------
def test_versoes_publicadas_sao_full_transitive():
    versions = [s for _, s in schema_history(SUBJECT)]
    assert check_history(versions, "FULL_TRANSITIVE") == []


def test_campo_novo_com_default_e_compativel():
    assert check(V2_OPCIONAL, [V1], "FULL_TRANSITIVE") == []


@pytest.mark.parametrize("mudanca, patch", [
    ("campo novo obrigatório", lambda fs: fs + [{"name": "payer_ispb", "type": "string"}]),
    ("campo removido sem default", lambda fs: [f for f in fs if f["name"] != "payee_key"]),
    ("tipo trocado (long -> string)",
     lambda fs: [{**f, "type": "string"} if f["name"] == "payer_account_id" else f for f in fs]),
    ("campo renomeado", lambda fs: [{**f, "name": "valor"} if f["name"] == "amount" else f for f in fs]),
])
def test_mudancas_que_quebram_sao_barradas(mudanca, patch):
    assert check(_evolve(patch), [V1], "FULL_TRANSITIVE"), mudanca


def test_armadilha_bytes_e_string_passam_na_regra():
    """O Avro (e o Registry) aceitam trocar bytes por string: são "promovíveis". Para o valor,
    que é decimal em bytes, isso passaria na checagem e quebraria o significado. Por isso a
    revisão humana do esquema continua valendo (veja docs/eventos-e-esquemas.md)."""
    valor_texto = _evolve(lambda fs: [{**f, "type": "string"} if f["name"] == "amount" else f for f in fs])
    assert check(valor_texto, [V1], "FULL_TRANSITIVE") == []


def test_backward_permite_o_que_full_barra():
    """BACKWARD aceita remover campo sem default (o leitor novo só ignora), FULL não: um
    consumidor antigo quebraria ao ler o evento novo."""
    sem_chave = _evolve(lambda fs: [f for f in fs if f["name"] != "payee_key"])
    assert check(sem_chave, [V1], "BACKWARD") == []
    assert check(sem_chave, [V1], "FULL") != []


def test_transitive_compara_com_todas_as_versoes():
    """v2 cria `canal` (int), v3 remove, v4 recria como string. Contra a última versão (v3) está
    tudo certo; contra a v2, não: um consumidor que reprocessar o tópico desde o começo quebraria."""
    v2 = _evolve(lambda fs: fs + [{"name": "canal", "type": "int", "default": 0}])
    v3 = V1
    v4 = _evolve(lambda fs: fs + [{"name": "canal", "type": "string", "default": ""}])
    assert check(v4, [V1, v2, v3], "FULL") == []
    assert check(v4, [V1, v2, v3], "FULL_TRANSITIVE") != []


def test_cli_schemas_check(capsys):
    from pix.__main__ import main

    assert main(["schemas", "check"]) == 0
    assert "compatíveis" in capsys.readouterr().out


def test_init_db_recusa_outbox_antigo_em_clob():
    from pix.repo_oracle import OracleRepo

    class Cur:
        def execute(self, *_a, **_k):
            pass

        def fetchone(self):
            return ("CLOB",)

    with pytest.raises(RuntimeError, match="Migrar para Avro"):
        OracleRepo._ensure_outbox_binary(Cur())
