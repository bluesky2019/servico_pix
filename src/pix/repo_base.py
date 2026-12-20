"""Fábrica de repositório conforme PIX_BACKEND."""

from __future__ import annotations

from .config import Settings
from .events import build_codec


def build_repo(settings: Settings):
    codec = build_codec(settings)
    if settings.backend == "memory":
        from .repo_memory import MemoryRepo

        repo = MemoryRepo(codec)
        repo.seed_demo()
        return repo
    from .repo_oracle import OracleRepo  # import tardio: memória não exige driver configurado

    return OracleRepo(settings, codec)
