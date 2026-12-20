"""Checagem de compatibilidade de esquemas Avro sem Schema Registry (CI e `pix schemas check`).

Segue as mesmas regras do Schema Registry da Confluent:

- BACKWARD: o esquema novo LÊ dados gravados com o anterior (atualize consumidores primeiro).
- FORWARD: o esquema anterior LÊ dados gravados com o novo (atualize produtores primeiro).
- FULL: as duas coisas.
- *_TRANSITIVE: contra todas as versões anteriores, não só a última.

O padrão do projeto é FULL_TRANSITIVE: produtor e consumidores podem ser atualizados em qualquer
ordem, e reprocessar o tópico desde o começo continua funcionando. Na prática, a única mudança
permitida é adicionar ou remover campo que tenha `default`.

Usa a biblioteca `avro` (Apache), instalada pelo extra `dev`.
"""

from __future__ import annotations

LEVELS = ("NONE", "BACKWARD", "BACKWARD_TRANSITIVE", "FORWARD", "FORWARD_TRANSITIVE",
          "FULL", "FULL_TRANSITIVE")


def _incompatibilities(reader: str, writer: str) -> list[str]:
    import avro.schema
    from avro.compatibility import ReaderWriterCompatibilityChecker, SchemaCompatibilityType

    r = ReaderWriterCompatibilityChecker().get_compatibility(avro.schema.parse(reader), avro.schema.parse(writer))
    if r.compatibility is SchemaCompatibilityType.compatible:
        return []
    kinds = sorted(i.value for i in r.incompatibilities)
    return [f"{', '.join(kinds)} em {', '.join(sorted(r.locations))} ({', '.join(sorted(map(str, r.messages)))})"]


def check(new: str, previous: list[str], level: str = "FULL_TRANSITIVE") -> list[str]:
    """Devolve a lista de problemas (vazia = compatível). `previous` em ordem, a última por fim."""
    level = level.upper()
    if level not in LEVELS:
        raise ValueError(f"Nível de compatibilidade inválido: {level!r}")
    if level == "NONE" or not previous:
        return []
    against = list(enumerate(previous, 1)) if level.endswith("_TRANSITIVE") else [(len(previous), previous[-1])]
    base = level.removesuffix("_TRANSITIVE")
    problems = []
    for n, old in against:
        if base in ("BACKWARD", "FULL"):
            problems += [f"v{n} -> novo (o novo não lê dados da v{n}): {p}" for p in _incompatibilities(new, old)]
        if base in ("FORWARD", "FULL"):
            problems += [f"novo -> v{n} (a v{n} não lê dados do novo): {p}" for p in _incompatibilities(old, new)]
    return problems


def check_history(versions: list[str], level: str = "FULL_TRANSITIVE") -> list[str]:
    """Confere cada versão contra as anteriores, como o Registry faria ao registrá-las em ordem."""
    problems = []
    for i in range(1, len(versions)):
        problems += [f"v{i + 1}: {p}" for p in check(versions[i], versions[:i], level)]
    return problems
