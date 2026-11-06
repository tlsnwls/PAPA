from dataclasses import dataclass


@dataclass(frozen=True)
class Prediction:
    value: float
    horizon_seconds: float

