from dataclasses import dataclass


@dataclass(frozen=True)
class DeploymentSnapshot:
    namespace: str
    name: str
    uid: str
    resource_version: str
    desired: int
    current: int
    ready: int
    available: int
    updated: int
    generation: int = 1
    observed_generation: int = 1
    paused: bool = False


@dataclass(frozen=True)
class PodIdentity:
    name: str
    uid: str
    container_id: str
    ready: bool
    cpu_request_cores: float | None
    cpu_limit_cores: float | None = None

    @property
    def key(self) -> str:
        return f"{self.uid}/{self.container_id}"


@dataclass(frozen=True)
class Inventory:
    deployment: DeploymentSnapshot
    pods: tuple[PodIdentity, ...]
    population_settled: bool = True

