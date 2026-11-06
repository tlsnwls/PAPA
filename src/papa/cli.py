"""Installable CLI: validate, inspect live prerequisites, observe, control and render."""

from __future__ import annotations

import argparse
import dataclasses
import json
import signal
import sys
import threading
import time
from pathlib import Path

from papa import __version__
from papa.actuators.dry_run import DryRunActuator
from papa.actuators.kubernetes import KubernetesActuator
from papa.config import load_config
from papa.controller.engine import ControllerEngine
from papa.controller.ownership import TargetLease
from papa.controller.scheduler import FixedCadenceScheduler
from papa.errors import ConfigError, ObservationError
from papa.observability.health import HealthServer, HealthState
from papa.observability.logging import atomic_status, emit
from papa.predictor.artifact import load_artifact, validate_model_config
from papa.predictor.ridge import RidgePredictor
from papa.pressure.estimator import PressureEstimator
from papa.telemetry.base import ClusterTelemetry
from papa.telemetry.kubernetes import KubernetesClient
from papa.telemetry.prometheus import PrometheusTelemetry


def predictor_for(config):
    if config.policy.type != "papa":
        return None
    artifact = load_artifact(config.prediction.model_path)
    validate_model_config(artifact, config)
    return RidgePredictor(artifact)


def runtime_objects(config):
    client = KubernetesClient.from_config(config.kubernetes)
    prom = PrometheusTelemetry(config.telemetry, config.target)
    
    return client, ClusterTelemetry(
        client,
        prom,
        config.target,
        config.required_signals,
        allow_hpa_observer=config.runtime.dry_run,
        retry_attempts=config.telemetry.observation_retry_attempts,
        retry_delay_seconds=config.telemetry.observation_retry_delay_seconds,
    )


def doctor_warnings(config, pods):
    warnings = []
    if any(p.cpu_limit_cores is None or p.cpu_limit_cores <= 0 for p in pods):
        warnings.append("one or more target containers has no positive CPU limit; evaluate quota applicability")

    model_name = Path(config.prediction.model_path).name if config.prediction.model_path else ""
    if (
        config.policy.type == "papa"
        and model_name == "papa-ridge-h20.json"
        and config.target.deployment != "pressure-service"
    ):
        warnings.append(
            "the pressure-service model is being used on another target; prediction and SLO validity must be established"
        )
    return warnings


def doctor(config):
    predictor_for(config)
    client, telemetry = runtime_objects(config)
    try:
        begin = time.monotonic()
        obs = telemetry.observe(time.time())
        if time.monotonic() - begin > config.runtime.max_observation_seconds:
            raise ObservationError("observation exceeded configured age budget")
        state = PressureEstimator(config.runtime.cadence_seconds, config.pressure.ema_half_life_seconds).update(obs)
        snapshot = obs.inventory.deployment
        checks = {
            "telemetry_complete": state.telemetry_complete,
            "population_settled": obs.inventory.population_settled,
            "replicas_in_bounds": config.scaling.min_replicas <= snapshot.desired <= config.scaling.max_replicas,
            "deployment_reconciled": snapshot.generation <= snapshot.observed_generation and snapshot.updated == snapshot.current,
            "deployment_unpaused": not snapshot.paused,
        }
        # SelfSubjectAccessReview evaluates authorization; it does not scale or create a Lease.
        if not config.runtime.dry_run:
            for key, group, resource, verb, name, subresource in [
                ("scale_update_allowed", "apps", "deployments", "update", config.target.deployment, "scale"),
                ("scale_get_allowed", "apps", "deployments", "get", config.target.deployment, "scale"),
                ("lease_create_allowed", "coordination.k8s.io", "leases", "create", None, None),
                ("lease_update_allowed", "coordination.k8s.io", "leases", "update", client.lease_name(config.target), None),
                ("lease_get_allowed", "coordination.k8s.io", "leases", "get", client.lease_name(config.target), None),
            ]:
                attrs = {"namespace": config.target.namespace, "verb": verb, "group": group, "resource": resource}
                if name:
                    attrs["name"] = name
                if subresource:
                    attrs["subresource"] = subresource
                response = client.request("POST", "/apis/authorization.k8s.io/v1/selfsubjectaccessreviews",
                                          {"apiVersion": "authorization.k8s.io/v1", "kind": "SelfSubjectAccessReview",
                                           "spec": {"resourceAttributes": attrs}})
                checks[key] = response.get("status", {}).get("allowed") is True
        warnings = doctor_warnings(config, obs.inventory.pods)
        emit({"event": "doctor", "ok": all(checks.values()), "checks": checks, "warnings": warnings,
              "deployment": snapshot, "pressure": state, "pods": obs.inventory.pods,
              "required_signals": sorted(config.required_signals),
              "queries": telemetry.prometheus.queries(obs.inventory.pods, config.required_signals)})
        return 0 if all(checks.values()) else 2
    finally:
        client.close()


def run(config, max_ticks=0):
    predictor = predictor_for(config)
    client, telemetry = runtime_objects(config)
    stop = threading.Event()
    previous_handlers = {}
    for sig in (signal.SIGTERM, signal.SIGINT):
        previous_handlers[sig] = signal.signal(sig, lambda *_: stop.set())
    health = HealthState(max(90, config.runtime.cadence_seconds * 3))
    server = None
    lease = None if config.runtime.dry_run else TargetLease(client, config.target)
    state = "stopped"
    try:
        if config.runtime.health_port:
            server = HealthServer(config.runtime.health_host, config.runtime.health_port, health)
            server.start()
        actuator = DryRunActuator() if config.runtime.dry_run else KubernetesActuator(client, config.target)
        engine = ControllerEngine(config, telemetry, actuator, predictor, lease=lease)
        emit({"event": "startup", "version": __version__, "python": sys.version.split()[0],
              "algorithm_profile": "papa-runtime-v1",
              "target": config.target, "policy": config.policy, "dry_run": config.runtime.dry_run})
        count = 0
        for tick in FixedCadenceScheduler(config.runtime.cadence_seconds).ticks(stop):
            record = engine.tick(tick)
            health.update(record["health"], record["reason"])
            emit(record)
            atomic_status(config.runtime.status_file, record)
            count += 1
            if max_ticks and count >= max_ticks:
                break
        return 0
    except Exception:
        state = "failed"
        raise
    finally:
        health.update(state, state)
        if lease:
            lease.release()
        if server:
            server.close()
        client.close()
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)
        atomic_status(config.runtime.status_file, {"event": "shutdown", "health": state, "epoch": time.time()})
        emit({"event": "shutdown", "health": state})


def main(argv=None):
    parser = argparse.ArgumentParser(description="PAPA pressure-aware Deployment controller")
    parser.add_argument("--version", action="version", version=__version__)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("validate-config", "doctor", "run", "dry-run", "render-manifests"):
        p = sub.add_parser(name)
        p.add_argument("--config", required=True, type=Path)
        if name in {"run", "dry-run"}:
            p.add_argument("--max-ticks", type=int, default=0, help="0 means continuous")
            if name == "run":
                p.add_argument("--dry-run", action="store_true", help="override config to disable writes")
        if name == "render-manifests":
            p.add_argument("--image", required=True)
            p.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    try:
        config = load_config(args.config)
        if args.command == "dry-run" or getattr(args, "dry_run", False):
            config = dataclasses.replace(config, runtime=dataclasses.replace(config.runtime, dry_run=True))
        model = predictor_for(config)
        if args.command == "validate-config":
            emit({"event": "configuration_valid",
                  "required_signals": sorted(config.required_signals), "dry_run": config.runtime.dry_run})
            return 0
        if args.command == "doctor":
            return doctor(config)
        if args.command == "render-manifests":
            from papa.manifests import render_manifests
            render_manifests(config, args.image, args.output)
            emit({"event": "manifests_rendered", "path": str(args.output)})
            return 0
        if args.max_ticks < 0:
            raise ConfigError("max-ticks cannot be negative")
        return run(config, args.max_ticks)
    except (ConfigError, ObservationError, OSError, ValueError) as exc:
        # Config/API failures get a concise diagnostic without a credential-bearing traceback.
        message = str(exc) if isinstance(exc, (ConfigError, ObservationError)) else type(exc).__name__
        emit({"event": "fatal", "error": type(exc).__name__, "message": message}, sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
