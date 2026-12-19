"""Exceções compartilhadas."""

from __future__ import annotations


class IdempotencyConflict(Exception):
    """Mesma Idempotency-Key reutilizada com corpo diferente."""
