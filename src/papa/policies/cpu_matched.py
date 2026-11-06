from papa.domain.decision import PolicySignal


class CpuMatchedPolicy:
    required_signals = frozenset({"cpu"})

    def __init__(self, threshold: float):
        self.threshold = threshold

    def evaluate(self, state, prediction=None):
        if state.cpu_utilization_mean is None:
            raise ValueError("CPU policy needs CPU utilization")
        return PolicySignal(state.cpu_utilization_mean >= self.threshold,
                            state.cpu_utilization_mean < self.threshold, self.threshold)

