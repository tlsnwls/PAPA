from typing import Protocol
from papa.domain.decision import PolicySignal
from papa.domain.prediction import Prediction
from papa.domain.pressure import PressureState


class ScalingPolicy(Protocol):
    required_signals: frozenset[str]

    def evaluate(self, state: PressureState, prediction: Prediction | None) -> PolicySignal: ...

