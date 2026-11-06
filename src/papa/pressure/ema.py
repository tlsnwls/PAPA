"""Causal fixed-cadence EMA (Exponential Moving Average), initialized with the first observed raw value."""

import math


class PodEMA:
    def __init__(self, cadence_seconds: float, half_life_seconds: float):
        if cadence_seconds <= 0 or half_life_seconds <= 0:
            raise ValueError("EMA cadence and half-life must be positive")
        self.alpha = 1.0 - 2.0 ** (-cadence_seconds / half_life_seconds)
        self.values: dict[str, float] = {}

    def update(self, key: str, raw: float) -> float:
        if not math.isfinite(raw) or raw < 0:
            raise ValueError("PSI must be finite and nonnegative")
        previous = self.values.get(key, raw)
        self.values[key] = self.alpha * raw + (1.0 - self.alpha) * previous
        return self.values[key]

    def retain(self, live_keys: set[str]) -> None:
        self.values = {k: v for k, v in self.values.items() if k in live_keys}

    def clear(self) -> None:
        self.values.clear()

