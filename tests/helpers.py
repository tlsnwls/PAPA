import dataclasses
from pathlib import Path

from papa.config import load_config
from papa.domain.deployment import DeploymentSnapshot, Inventory, PodIdentity
from papa.domain.pressure import PressureState
from papa.domain.telemetry import Observation, PodSignals

ROOT = Path(__file__).resolve().parents[1]


def config(policy="papa", **runtime):
    c = load_config(ROOT / "configs/pressure-service-papa.yaml")
    return dataclasses.replace(
        c,
        target=dataclasses.replace(
            c.target,
            namespace="test-app",
            deployment="target-service-v1",
            container="target-service",
        ),
        telemetry=dataclasses.replace(c.telemetry, mode="runtime"),
        policy=dataclasses.replace(c.policy, type=policy),
        runtime=dataclasses.replace(
            c.runtime, **{"warmup_seconds": 0, **runtime}
        ),
    )


def inventory(n=2, *, ready=None, current=None, available=None, updated=None, uid="dep-1", generation=1, observed=1, settled=True):
    current = n if current is None else current
    ready = current if ready is None else ready
    d = DeploymentSnapshot("test-app", "target-service-v1", uid, "42", n, current, ready,
                           ready if available is None else available, current if updated is None else updated,
                           generation, observed)
    return Inventory(d, tuple(PodIdentity(f"target-service-v1-p{i}", f"uid{i}", "target-service", i < ready, .3, .3)
                              for i in range(current)), settled)


def pressure(psi=.1, throttle=.1, cpu=.5, complete=True):
    return PressureState(psi, throttle, cpu, ("p1",), () if complete else ("p2",), complete, 1 if complete else .5)


def observation(inv=None, psi=.1, throttle=.1, cpu=.15, required=frozenset({"psi", "throttle"}), epoch=1000):
    inv = inv or inventory()
    return Observation(epoch, inv, {p.name: PodSignals(cpu, psi, throttle) for p in inv.pods}, required)

