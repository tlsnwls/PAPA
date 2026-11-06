"""Frozen Ridge inference without NumPy, sklearn, joblib or executable artifacts."""

import math
from papa.domain.prediction import Prediction


class RidgePredictor:
    def __init__(self, artifact):
        self.artifact = artifact
        self.required_history_steps = artifact.history_steps

    def predict(self, history):
        rows = tuple(history)
        a = self.artifact
        if len(rows) != a.history_steps or any(len(row) != 2 for row in rows):
            raise ValueError("prediction history shape mismatch")
        values = [v for row in rows for v in row]
        if any(not math.isfinite(x) for x in values):
            raise ValueError("non-finite model input")
        # Normalize per feature before flattening, exactly as the Stage 7 source.
        terms = [w * ((v - a.normalization_mean[i % 2]) / a.normalization_std[i % 2])
                 for i, (w, v) in enumerate(zip(a.coefficients, values, strict=True))]
        value = math.fsum(terms) + a.intercept
        if not math.isfinite(value):
            raise ValueError("non-finite model output")
        # No clipping: the original predictor is unbounded linear regression.
        return Prediction(value, a.horizon_seconds)

