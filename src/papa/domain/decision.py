from dataclasses import dataclass


@dataclass(frozen=True)
class PolicySignal:
    up: bool
    down: bool
    threshold: float


@dataclass(frozen=True)
class ScalingDecision:
    action: str
    current_replicas: int
    target_replicas: int
    reason: str


@dataclass(frozen=True)
class ActuationResult:
    applied: bool
    target_replicas: int
    reason: str

