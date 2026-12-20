"""Score de risco offline (sem chave de API).

Usa IsolationForest treinado em dados SINTÉTICOS de comportamento "normal" quando o
scikit-learn está instalado; senão cai numa heurística linear. O score NÃO é calibrado:
serve para ordenar casos para revisão humana, não para decidir.
"""

from __future__ import annotations

import math

from . import synthetic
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
        X = np.array([f.vector() for f in synthetic.normal(seed, 4000)])
        return IsolationForest(n_estimators=200, random_state=seed).fit(X)

    def score(self, f: Features) -> float:
        """Risco em [0, 1]; maior = mais anômalo."""
        if self._forest is not None:
            raw = float(self._forest.score_samples(np.array([f.vector()]))[0])  # ~ -0.3 normal, -0.7 anômalo
            return _sigmoid(-(raw + 0.5) * 12.0)
        return self._heuristic(f)

    def score_many(self, feats: list[Features]) -> list[float]:
        """Pontua vários de uma vez (avaliação offline e referência de drift)."""
        if self._forest is not None and feats:
            raw = self._forest.score_samples(np.array([f.vector() for f in feats]))
            return [_sigmoid(-(float(r) + 0.5) * 12.0) for r in raw]
        return [self.score(f) for f in feats]

    @staticmethod
    def _heuristic(f: Features) -> float:
        z = (
            0.35 * math.log1p(f.amount) + 0.9 * f.is_night + 0.08 * min(f.amount_ratio, 50.0)
            + 0.5 * f.recent_count + 0.6 * f.new_payee - 3.5
        )
        return _sigmoid(z)
