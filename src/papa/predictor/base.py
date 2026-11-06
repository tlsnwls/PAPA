from typing import Protocol
from papa.domain.prediction import Prediction


class Predictor(Protocol):
    required_history_steps: int

    def predict(self, history) -> Prediction: ...

