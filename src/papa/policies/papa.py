from papa.domain.decision import PolicySignal


class PapaPolicy:
    required_signals = frozenset({"psi", "throttle"})

    def __init__(self, threshold: float):
        self.threshold = threshold

    def evaluate(self, state, prediction=None):
        if state.psi_ema_max_hl40 is None:
            raise ValueError("PAPA needs current PSI")
        return PolicySignal(prediction is not None and prediction.value >= self.threshold,
                            state.psi_ema_max_hl40 < self.threshold, self.threshold)

