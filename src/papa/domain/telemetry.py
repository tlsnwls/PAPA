from dataclasses import dataclass, field
from typing import Any
from papa.domain.deployment import Inventory


@dataclass(frozen=True)
class PodSignals:
    cpu_cores: float | None = None
    cpu_psi: float | None = None
    throttle_ratio: float | None = None


@dataclass(frozen=True)
class Observation:
    epoch: float
    inventory: Inventory
    signals: dict[str, PodSignals]
    required_signals: frozenset[str]
    telemetry_attempts: int = 1
    telemetry_retry_used: bool = False
    telemetry_attempt_history: tuple[dict[str, Any], ...] = field(default_factory=tuple)
    telemetry_failure_reasons: dict[str, dict[str, Any]] = field(default_factory=dict)
