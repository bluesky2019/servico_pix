"""Fábrica de repositório conforme PIX_BACKEND."""

from __future__ import annotations

from .config import Settings


def build_repo(settings: Settings):
    if settings.backend == "memory":
        from .repo_memory import MemoryRepo

        repo = MemoryRepo()
        repo.seed_demo()
        return repo
    from .repo_oracle import OracleRepo  # import tardio: memória não exige driver configurado

    return OracleRepo(settings)
