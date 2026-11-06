"""Classify partial target telemetry without hiding established-Pod loss."""

from __future__ import annotations

from dataclasses import dataclass

from papa.domain.telemetry import Observation


@dataclass(frozen=True)
class TelemetryContinuityState:
    status: str
    observable_pods: tuple[str, ...]
    missing_metric_pods: tuple[str, ...]
    new_pod_settling_pods: tuple[str, ...]
    established_pod_metric_loss_pods: tuple[str, ...]
    timed_out_new_pods: tuple[str, ...]
    hard_failure: bool


class TelemetryContinuity:
    """Track target-container identities across ticks.

    A container becomes established after one complete required-signal sample.
    Missing telemetry is tolerated only for a newly seen container, only while
    another target container remains observable, and only within the configured
    settling interval.
    """

    def __init__(self, settling_seconds: float):
        self.settling_seconds = settling_seconds
        self.established: set[str] = set()
        self.first_seen: dict[str, float] = {}

    def reset(self) -> None:
        self.established.clear()
        self.first_seen.clear()

    @staticmethod
    def _complete(observation: Observation, pod_name: str) -> bool:
        signals = observation.signals.get(pod_name)
        if signals is None:
            return False
        values = {
            "cpu": signals.cpu_cores,
            "psi": signals.cpu_psi,
            "throttle": signals.throttle_ratio,
        }
        return all(values[name] is not None for name in observation.required_signals)

    def classify(self, observation: Observation, now: float) -> TelemetryContinuityState:
        pods = observation.inventory.pods
        active_keys = {pod.key for pod in pods}
        self.established.intersection_update(active_keys)
        self.first_seen = {key: seen for key, seen in self.first_seen.items() if key in active_keys}
        for pod in pods:
            self.first_seen.setdefault(pod.key, now)

        observable = tuple(pod.name for pod in pods if self._complete(observation, pod.name))
        missing_pods = tuple(pod for pod in pods if not self._complete(observation, pod.name))
        missing = tuple(pod.name for pod in missing_pods)
        established_loss = tuple(pod.name for pod in missing_pods if pod.key in self.established)
        new_missing = tuple(pod for pod in missing_pods if pod.key not in self.established)
        timed_out = tuple(
            pod.name
            for pod in new_missing
            if now - self.first_seen[pod.key] >= self.settling_seconds
        )

        # A complete first sample promotes the exact Pod/container identity.
        self.established.update(pod.key for pod in pods if self._complete(observation, pod.name))

        if established_loss:
            status = "established_pod_metric_loss"
        elif timed_out:
            status = "new_pod_metric_timeout"
        elif missing and not observable:
            status = "no_observable_running_target"
        elif missing:
            status = "new_pod_settling"
        else:
            status = "complete"
        hard_failure = status not in {"complete", "new_pod_settling"}
        return TelemetryContinuityState(
            status=status,
            observable_pods=observable,
            missing_metric_pods=missing,
            new_pod_settling_pods=tuple(pod.name for pod in new_missing),
            established_pod_metric_loss_pods=established_loss,
            timed_out_new_pods=timed_out,
            hard_failure=hard_failure,
        )
