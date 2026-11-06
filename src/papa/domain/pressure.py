from dataclasses import dataclass


@dataclass(frozen=True)
class PressureState:
    psi_ema_max_hl40: float | None
    throttle_mean: float | None
    cpu_utilization_mean: float | None
    observable_pods: tuple[str, ...]
    missing_metric_pods: tuple[str, ...]
    telemetry_complete: bool
    coverage: float

