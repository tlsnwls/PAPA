from typing import Protocol
from papa.domain.deployment import DeploymentSnapshot
from papa.domain.decision import ActuationResult


class Actuator(Protocol):
    def scale(self, snapshot: DeploymentSnapshot, target_replicas: int) -> ActuationResult: ...

