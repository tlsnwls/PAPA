import time
from typing import Protocol
from papa.domain.telemetry import Observation
from papa.errors import ObservationError


class TelemetryProvider(Protocol):
    def observe(self, evaluation_time: float) -> Observation: ...


class ClusterTelemetry:
    def __init__(self, 
                 kubernetes, 
                 prometheus, 
                 target, 
                 required_signals, 
                 *,
                 allow_hpa_observer=False,
                 retry_attempts=1, 
                 retry_delay_seconds=0.0, 
                 sleeper=time.sleep):
        self.kubernetes = kubernetes
        self.prometheus = prometheus
        self.target, self.required_signals = target, required_signals
        self.allow_hpa_observer = allow_hpa_observer
        self.retry_attempts = retry_attempts
        self.retry_delay_seconds = retry_delay_seconds
        self.sleeper = sleeper

    def _missing(self, inventory, signals):
        missing = []
        for pod in inventory.pods:
            values = signals.get(pod.name)
            if values is None or any(getattr(values, {
                "cpu": "cpu_cores", "psi": "cpu_psi", "throttle": "throttle_ratio"
            }[signal]) is None for signal in self.required_signals):
                missing.append(pod.name)
        return tuple(missing)

    def observe(self, evaluation_time):
        try:
            if not self.allow_hpa_observer:
                self.kubernetes.assert_no_hpa(self.target)
            inventory = self.kubernetes.inventory(self.target)
            history = []
            signals = {}
            reasons = {}
            for attempt in range(1, self.retry_attempts + 1):
                if self.retry_attempts == 1:
                    # Preserve the pre-v3 fast path for every existing configuration.
                    signals = self.prometheus.sample(
                        inventory, self.required_signals, evaluation_time
                    )
                    reasons = {}
                else:
                    signals, reasons = self.prometheus.sample_with_diagnostics(
                        inventory, self.required_signals, evaluation_time
                    )
                missing = self._missing(inventory, signals)
                history.append({
                    "attempt": attempt,
                    "missing_metric_pods": missing,
                    "failure_reasons": reasons,
                })
                if not missing:
                    break
                if attempt < self.retry_attempts:
                    self.sleeper(self.retry_delay_seconds)
        except (KeyError, TypeError, ValueError, IndexError) as exc:
            raise ObservationError(f"malformed telemetry/API response: {type(exc).__name__}") from None
        return Observation(
            evaluation_time,
            inventory,
            signals,
            self.required_signals,
            telemetry_attempts=len(history),
            telemetry_retry_used=len(history) > 1,
            telemetry_attempt_history=tuple(history),
            telemetry_failure_reasons=reasons,
        )
