"""Score de risco offline (sem chave de API).

Usa IsolationForest treinado em dados SINTÉTICOS de comportamento "normal" quando o
scikit-learn está instalado; senão cai numa heurística linear. O score NÃO é calibrado:
serve para ordenar casos para revisão humana, não para decidir.
"""

from __future__ import annotations

import math

from .features import Features

try:  # scikit-learn é opcional (extra [ai])
    import numpy as np
    from sklearn.ensemble import IsolationForest
except ImportError:  # pragma: no cover - depende do ambiente
    np = None
    IsolationForest = None


def _sigmoid(x: float) -> float:
    return 1.0 / (1.0 + math.exp(-x))


class RiskModel:
    def __init__(self, seed: int = 42) -> None:
        self._forest = None
        if IsolationForest is not None:
            self._forest = self._train(seed)
            self.version = "iforest-synth-v1"
        else:
            self.version = "heuristic-v1"

    @staticmethod
    def _train(seed: int):
        rng = np.random.default_rng(seed)
        n = 4000
        amount = rng.lognormal(mean=math.log(150), sigma=0.9, size=n)
        X = np.column_stack([
            np.log1p(amount),
            (rng.random(n) < 0.08).astype(float),  # raramente de madrugada
            np.clip(rng.lognormal(0.0, 0.4, n), 0, 50),  # valor parecido com o histórico
            rng.poisson(0.3, n).astype(float),  # poucas transações em 10 min
            (rng.random(n) < 0.3).astype(float),  # às vezes recebedor novo
        ])
        return IsolationForest(n_estimators=200, random_state=seed).fit(X)

    def score(self, f: Features) -> float:
        """Risco em [0, 1]; maior = mais anômalo."""
        if self._forest is not None:
            raw = float(self._forest.score_samples(np.array([f.vector()]))[0])  # ~ -0.3 normal, -0.7 anômalo
            return _sigmoid(-(raw + 0.5) * 12.0)
        z = (
            0.35 * math.log1p(f.amount) + 0.9 * f.is_night + 0.08 * min(f.amount_ratio, 50.0)
            + 0.5 * f.recent_count + 0.6 * f.new_payee - 3.5
        )
        return _sigmoid(z)
