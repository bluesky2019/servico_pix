"""Dados SINTÉTICOS para treinar, servir de referência de drift e testar o modelo.

- `normal`: comportamento comum (o mesmo gerador usado no treino do IsolationForest).
- `golden_set`: normais + padrões de fraude conhecidos, com rótulo. Serve de teste de regressão
  do modelo (AUC mínima no CI), não de estimativa de desempenho em produção.
"""

from __future__ import annotations

import math
import random

from .features import Features

try:
    import numpy as np
except ImportError:  # pragma: no cover - numpy vem com o extra [ai]
    np = None


def normal(seed: int, n: int) -> list[Features]:
    if np is not None:
        rng = np.random.default_rng(seed)
        amount = rng.lognormal(mean=math.log(150), sigma=0.9, size=n)
        night = rng.random(n) < 0.08  # raramente de madrugada
        ratio = np.clip(rng.lognormal(0.0, 0.4, n), 0, 50)  # valor parecido com o histórico
        recent = rng.poisson(0.3, n)  # poucas transações em 10 min
        new_payee = rng.random(n) < 0.3  # às vezes recebedor novo
        return [Features(float(a), bool(ni), float(r), int(c), bool(p))
                for a, ni, r, c, p in zip(amount, night, ratio, recent, new_payee)]
    rnd = random.Random(seed)  # mesmo formato, sem numpy (sequência diferente)
    return [Features(rnd.lognormvariate(math.log(150), 0.9), rnd.random() < 0.08,
                     min(rnd.lognormvariate(0.0, 0.4), 50.0), _poisson(rnd, 0.3), rnd.random() < 0.3)
            for _ in range(n)]


def _poisson(rnd: random.Random, lam: float) -> int:
    k, p, limit = 0, 1.0, math.exp(-lam)
    while True:
        p *= rnd.random()
        if p <= limit:
            return k
        k += 1


def fraud_patterns(seed: int, n: int) -> list[Features]:
    """Três padrões didáticos: conta tomada à noite, rajada para recebedor novo, valor fora do perfil."""
    rnd = random.Random(seed)
    out: list[Features] = []
    for i in range(n):
        kind = i % 3
        if kind == 0:  # conta tomada: madrugada, valor muito acima do histórico, recebedor novo
            ratio = rnd.uniform(8, 40)
            out.append(Features(150 * ratio * rnd.uniform(0.7, 1.3), True, ratio, rnd.randint(0, 2), True))
        elif kind == 1:  # rajada: muitas transações em 10 min para recebedor novo
            out.append(Features(rnd.uniform(200, 2000), rnd.random() < 0.3, rnd.uniform(1, 6),
                                rnd.randint(4, 9), True))
        else:  # valor fora do perfil em horário comercial
            ratio = rnd.uniform(15, 50)
            out.append(Features(150 * ratio * rnd.uniform(0.8, 1.5), False, ratio, rnd.randint(0, 1),
                                rnd.random() < 0.8))
    return out


def golden_set(seed: int = 7, n_normal: int = 1500, n_fraud: int = 150) -> tuple[list[Features], list[int]]:
    feats = normal(seed, n_normal) + fraud_patterns(seed, n_fraud)
    return feats, [0] * n_normal + [1] * n_fraud
