"""Serialização dos eventos do outbox: Avro + Schema Registry, com JSON como formato legado.

O evento é serializado UMA vez, na mesma transação que grava o outbox, e os bytes vão para a
coluna `outbox.payload` (BLOB). Daí em diante ninguém mexe neles: o relay publica os bytes e o
Debezium também (`BinaryDataConverter`). Assim os dois caminhos entregam exatamente a mesma
mensagem, e o esquema vale para os dois.

Formato no Kafka (o "wire format" da Confluent, lido por qualquer cliente compatível):

    byte 0      0x00 (magic byte)
    bytes 1-4   id do esquema no Schema Registry (big-endian)
    resto       registro Avro binário

Na leitura, o consumidor aceita os dois formatos: começa com 0x00 é Avro, começa com `{` é o
JSON antigo. É isso que permite migrar sem parar nada (consumidores primeiro, produtor depois).
O esquema do produtor (writer) vem do Registry pelo id; o do consumidor (reader) é o que está
neste pacote. O Avro resolve a diferença entre os dois, e é isso que torna a evolução segura.
"""

from __future__ import annotations

import json
import re
import threading
from datetime import datetime
from importlib import resources
from typing import Any

from .domain import money

AVRO, JSON = "avro", "json"
FORMATS = {AVRO, JSON}
MAGIC_AVRO = 0
_VERSION_FILE = re.compile(r"^v(\d+)\.avsc$")


class RegistryUnavailable(Exception):
    """Falha transitória ao falar com o Schema Registry. NÃO é culpa da mensagem: o consumidor
    espera e tenta a mesma mensagem de novo, em vez de mandá-la para a DLT."""


_NETWORK_MODULES = ("httpx", "httpcore", "requests", "urllib3")  # inclui httpx2/httpcore2


def _is_network_error(exc: BaseException | None) -> bool:
    """Erro de rede em qualquer ponto da cadeia de exceções (o cliente embrulha as do httpx)."""
    seen = set()
    while exc is not None and id(exc) not in seen:
        seen.add(id(exc))
        if isinstance(exc, (OSError, TimeoutError)) or type(exc).__module__.startswith(_NETWORK_MODULES):
            return True
        exc = exc.__cause__ or exc.__context__
    return False


def subject_for(topic: str) -> str:
    """TopicNameStrategy: um subject por tópico (`pix.payments-value`). Liquidado e rejeitado
    dividem o mesmo esquema, para continuarem no mesmo tópico e na mesma ordem por pagador."""
    return f"{topic}-value"


def schema_history(subject: str) -> list[tuple[int, str]]:
    """Todas as versões do esquema guardadas no pacote, em ordem: [(1, avsc), (2, avsc), ...].

    Regra: um arquivo vN.avsc publicado nunca muda. Evolução = novo arquivo vN+1. O teste de
    compatibilidade confere cada versão contra todas as anteriores."""
    folder = resources.files("pix").joinpath("schemas", subject)
    if not folder.is_dir():
        raise FileNotFoundError(f"Nenhum esquema para o subject {subject!r} em pix/schemas/")
    found = []
    for f in folder.iterdir():
        m = _VERSION_FILE.match(f.name)
        if m:
            found.append((int(m.group(1)), f.read_text(encoding="utf-8")))
    found.sort()
    numbers = [n for n, _ in found]
    if numbers != list(range(1, len(found) + 1)):
        raise ValueError(f"Versões de {subject} fora de sequência: {numbers}")
    return found


def current_schema(subject: str) -> str:
    return schema_history(subject)[-1][1]


# ---- envelope (dict usado pelos consumidores) <-> registro Avro ---------------
def to_avro(envelope: dict) -> dict:
    d = envelope["data"]
    return {
        **envelope,
        "occurred_at": datetime.fromisoformat(envelope["occurred_at"]),
        "data": {**d, "amount": money(d["amount"])},
    }


def from_avro(record: dict) -> dict:
    """Devolve o mesmo dict que o JSON produzia: os consumidores não sabem qual formato chegou."""
    d = record["data"]
    return {
        **record,
        "event_id": str(record["event_id"]),
        "occurred_at": record["occurred_at"].isoformat(),
        "data": {**d, "amount": format(money(d["amount"]), "f")},
    }


# ---- Schema Registry ------------------------------------------------------------
_mock_clients: dict[str, Any] = {}
_mock_lock = threading.Lock()


def registry_client(url: str, basic_auth: str | None = None):
    """Cliente do Schema Registry. `mock://nome` dá um registry em memória (demo e testes),
    compartilhado por nome para que quem grava e quem lê vejam os mesmos ids."""
    from confluent_kafka.schema_registry import SchemaRegistryClient

    conf: dict[str, Any] = {"url": url}
    if basic_auth:
        conf["basic.auth.user.info"] = basic_auth
    if url.startswith("mock://"):
        with _mock_lock:
            if url not in _mock_clients:
                _mock_clients[url] = SchemaRegistryClient.new_client(conf)
            return _mock_clients[url]
    return SchemaRegistryClient(conf)


class EventCodec:
    """Grava no formato configurado; lê os dois (Avro e JSON legado)."""

    def __init__(self, fmt: str, topic: str, registry=None, auto_register: bool = False,
                 schema: str | None = None) -> None:
        if fmt not in FORMATS:
            raise ValueError(f"Formato de evento inválido: {fmt!r} (use 'avro' ou 'json')")
        if fmt == AVRO and registry is None:
            raise ValueError("PIX_EVENT_FORMAT=avro exige um Schema Registry (SCHEMA_REGISTRY_URL)")
        self.format, self.topic, self.registry = fmt, topic, registry
        self.subject = subject_for(topic)
        self._schema = schema or current_schema(self.subject)  # `schema`: só para testes de evolução
        self._auto_register = auto_register
        self._serializer = None
        self._deserializer = None
        self._lock = threading.Lock()

    @classmethod
    def json(cls, topic: str = "pix.payments") -> "EventCodec":
        return cls(JSON, topic)

    # ---- escrita ---------------------------------------------------------------
    def _avro_serializer(self):
        with self._lock:
            if self._serializer is None:
                from confluent_kafka.schema_registry.avro import AvroSerializer

                self._serializer = AvroSerializer(
                    self.registry, self._schema, lambda env, _ctx: to_avro(env),
                    # Em produção o esquema é registrado antes do deploy (`pix schemas register`),
                    # e a aplicação só procura o id. Assim um esquema incompatível nunca entra
                    # pelo caminho de um pagamento.
                    conf={"auto.register.schemas": self._auto_register, "normalize.schemas": True},
                )
            return self._serializer

    def encode(self, envelope: dict) -> bytes:
        if self.format == JSON:
            return json.dumps(envelope, ensure_ascii=False).encode("utf-8")
        from confluent_kafka.serialization import MessageField, SerializationContext

        return self._avro_serializer()(envelope, SerializationContext(self.topic, MessageField.VALUE))

    def warm_up(self) -> None:
        """Resolve o id do esquema agora (a resposta fica em cache no cliente).

        Chame na subida: se o Registry estiver fora ou o esquema não estiver registrado, o
        processo falha logo, e não no primeiro Pix. Depois disso, uma queda do Registry não
        afeta o ramo síncrono: o id já está em cache."""
        if self.format == AVRO:
            self.encode(_SAMPLE)

    # ---- leitura ---------------------------------------------------------------
    def _avro_deserializer(self):
        with self._lock:
            if self._deserializer is None:
                if self.registry is None:
                    raise ValueError("Mensagem Avro recebida, mas SCHEMA_REGISTRY_URL não está configurado")
                from confluent_kafka.schema_registry.avro import AvroDeserializer

                # schema_str = esquema de LEITURA deste consumidor. O de escrita vem do Registry.
                self._deserializer = AvroDeserializer(
                    self.registry, self._schema, lambda rec, _ctx: from_avro(rec),
                )
            return self._deserializer

    def decode(self, data: bytes | bytearray | memoryview | None) -> dict:
        """bytes da mensagem -> envelope. Formato desconhecido levanta ValueError (vai para a DLT)."""
        if not data:
            raise ValueError("mensagem vazia")
        data = bytes(data)
        if data[0] == MAGIC_AVRO:
            from confluent_kafka.schema_registry import SchemaRegistryError
            from confluent_kafka.serialization import MessageField, SerializationContext

            try:
                return self._avro_deserializer()(data, SerializationContext(self.topic, MessageField.VALUE))
            except SchemaRegistryError as exc:
                if exc.http_status_code == 404:  # id de esquema que o Registry não conhece
                    raise ValueError(f"esquema desconhecido no Registry: {exc}") from exc
                raise RegistryUnavailable(str(exc)) from exc  # 5xx, 401, 429...: tenta de novo
            except ValueError:
                raise
            except Exception as exc:  # noqa: BLE001 - rede fora ou bytes corrompidos
                if _is_network_error(exc):
                    raise RegistryUnavailable(str(exc)) from exc
                raise ValueError(f"Avro inválido: {exc}") from exc
        if data[:1] == b"{":
            return json.loads(data)
        raise ValueError(f"formato de mensagem desconhecido (primeiro byte 0x{data[0]:02x})")


def build_codec(settings) -> EventCodec:
    registry = None
    if settings.schema_registry_url:
        registry = registry_client(settings.schema_registry_url, settings.schema_registry_basic_auth)
    auto = settings.schema_auto_register or settings.schema_registry_url.startswith("mock://")
    return EventCodec(settings.event_format, settings.topic, registry, auto_register=auto)


_SAMPLE = {
    "event_id": "00000000-0000-4000-8000-000000000000",
    "type": "pix.payment.settled",
    "version": 1,
    "occurred_at": "2026-01-01T00:00:00+00:00",
    "correlation_id": "warm-up",
    "data": {"end_to_end_id": "E00000000202601010000warmup00000", "status": "ACSC", "reason": None,
             "payer_account_id": 1, "payee_account_id": 2, "payee_key": "warm-up", "amount": "0.01"},
}
