from papa.domain.decision import PolicySignal


class PsiReactivePolicy:
    required_signals = frozenset({"psi"})

    def __init__(self, threshold: float):
        self.threshold = threshold

    def evaluate(self, state, prediction=None):
        if state.psi_ema_max_hl40 is None:
            raise ValueError("PSI policy needs current PSI")
        return PolicySignal(state.psi_ema_max_hl40 >= self.threshold,
                            state.psi_ema_max_hl40 < self.threshold, self.threshold)

