"""Aggregate only observable target containers, including NotReady containers."""

import math
from papa.domain.pressure import PressureState
from papa.domain.telemetry import Observation
from papa.errors import ObservationError
from papa.pressure.ema import PodEMA


class PressureEstimator:
    def __init__(self, cadence_seconds=20.0, half_life_seconds=40.0):
        self.ema = PodEMA(cadence_seconds, half_life_seconds)

    def reset(self):
        self.ema.clear()

    def update(self, observation: Observation) -> PressureState:
        pods = observation.inventory.pods
        self.ema.retain({p.key for p in pods})
        observed, missing, psis, throttles, cpus = [], [], [], [], []
        for pod in pods:
            s = observation.signals.get(pod.name)
            fields = {} if s is None else {"cpu": s.cpu_cores, "psi": s.cpu_psi, "throttle": s.throttle_ratio}
            if any(fields.get(key) is None for key in observation.required_signals):
                missing.append(pod.name)
                continue
            for key in observation.required_signals:
                value = fields[key]
                if not math.isfinite(value) or value < 0 or (key == "throttle" and value > 1.000001):
                    raise ObservationError(f"invalid {key} value for {pod.name}")
            if "cpu" in observation.required_signals and (pod.cpu_request_cores is None or pod.cpu_request_cores <= 0):
                raise ObservationError(f"target container CPU request missing for {pod.name}")
            observed.append(pod.name)
            if "psi" in observation.required_signals:
                psis.append(self.ema.update(pod.key, s.cpu_psi))
            if "throttle" in observation.required_signals:
                throttles.append(s.throttle_ratio)
            if "cpu" in observation.required_signals:
                cpus.append(s.cpu_cores / pod.cpu_request_cores)
        if not observed:
            raise ObservationError("no observable Running target containers")
        return PressureState(max(psis) if psis else None,
                             math.fsum(throttles) / len(throttles) if throttles else None,
                             math.fsum(cpus) / len(cpus) if cpus else None,
                             tuple(observed), tuple(missing), not missing,
                             len(observed) / len(pods))

