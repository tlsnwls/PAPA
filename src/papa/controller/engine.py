"""Orchestration of independent observation, inference, guards and actuation."""

import time
from papa.controller.guards import DecisionGuards
from papa.domain.decision import ActuationResult
from papa.errors import ActuationError, ObservationError
from papa.history.buffer import FeatureHistory
from papa.policies.cpu_matched import CpuMatchedPolicy
from papa.policies.papa import PapaPolicy
from papa.policies.psi_reactive import PsiReactivePolicy
from papa.pressure.estimator import PressureEstimator
from papa.telemetry.continuity import TelemetryContinuity


class ControllerEngine:
    def __init__(self, config, telemetry, actuator, predictor=None, *, lease=None, clock=time.monotonic, wall_clock=time.time):
        self.config, self.telemetry, self.actuator, self.predictor = config, telemetry, actuator, predictor
        self.lease, self.clock, self.wall_clock = lease, clock, wall_clock
        policies = {"papa": PapaPolicy, "psi_reactive": PsiReactivePolicy, "cpu_matched": CpuMatchedPolicy}
        threshold = config.policy.cpu_target_utilization if config.policy.type == "cpu_matched" else config.policy.pressure_threshold
        self.policy = policies[config.policy.type](threshold)
        if config.policy.type == "papa" and predictor is None:
            raise ValueError("PAPA requires a predictor")
        self.estimator = PressureEstimator(config.runtime.cadence_seconds, config.pressure.ema_half_life_seconds)
        self.continuity = TelemetryContinuity(config.runtime.new_pod_settling_seconds)
        self.history = FeatureHistory(predictor.required_history_steps, max_held_steps=config.runtime.max_held_history_steps) if predictor else None
        self.guards = DecisionGuards(config.scaling)
        self.started = clock()
        self.last_tick = None
        self.last_epoch = None
        self.deployment_uid = None
        self.pending_target = None
        self.pending_source_resource_version = None

    def invalidate(self):
        self.guards.dwell.reset()
        if self.history:
            self.history.clear()
        self.estimator.reset()

    def process_state(self, inventory, pressure, now, enabled=True):
        """Also the replay seam: aggregate traces cannot reconstruct raw Pod EMA."""
        history_source, prediction = "not_required", None
        if self.history:
            history_source = self.history.append([pressure.psi_ema_max_hl40, pressure.throttle_mean], pressure.telemetry_complete)
            if self.history.ready:
                prediction = self.predictor.predict(self.history.rows)
        signal = self.policy.evaluate(pressure, prediction)
        history_ready = self.config.policy.type != "papa" or (self.history is not None and self.history.ready)
        decision = self.guards.decide(inventory, pressure, signal, now, enabled, history_ready)
        return {"pressure": pressure, "prediction": prediction, "signal": signal,
                "history_input_source": history_source, "history_steps_available": len(self.history.rows) if self.history else 0,
                "history_ready": history_ready, "decision": decision}

    def tick(self, tick, *, enabled=True):
        c = self.config
        record = {"schema_version": 1, "event": "tick", "tick": tick.index, "epoch": tick.epoch,
                  "monotonic_time": tick.monotonic_time, "tick_lag_seconds": tick.lag_seconds,
                  "dry_run": c.runtime.dry_run, "sample_valid": False, "error": None,
                  "target": c.target,
                  "health": "degraded", "reason": "observation_error"}
        now = tick.monotonic_time
        if self.last_tick is not None:
            elapsed = now - self.last_tick
            wall_elapsed = tick.epoch - self.last_epoch
            if elapsed <= 0 or elapsed > c.runtime.max_gap_seconds or abs(wall_elapsed - elapsed) > 2:
                self.invalidate()
                record["history_reset"] = "cadence_gap_or_clock_discontinuity"
        self.last_tick, self.last_epoch = now, tick.epoch
        try:
            if self.lease:
                self.lease.renew(self.wall_clock())
            observation = self.telemetry.observe(tick.epoch)
            record["telemetry_attempts"] = observation.telemetry_attempts
            record["telemetry_retry_used"] = observation.telemetry_retry_used
            record["telemetry_attempt_history"] = observation.telemetry_attempt_history
            record["telemetry_failure_reasons"] = observation.telemetry_failure_reasons
            if self.clock() - now > c.runtime.max_observation_seconds:
                raise ObservationError("observation exceeded actuation age budget")
            inventory = observation.inventory
            record["deployment"] = inventory.deployment
            record["running_pods"] = [p.name for p in inventory.pods]
            record["ready_target_containers"] = [p.name for p in inventory.pods if p.ready]
            if self.deployment_uid != inventory.deployment.uid:
                self.invalidate()
                self.continuity.reset()
                self.pending_target = None
                self.pending_source_resource_version = None
                self.deployment_uid = inventory.deployment.uid
            continuity = self.continuity.classify(observation, now)
            record["telemetry_continuity"] = continuity
            if continuity.hard_failure:
                detail = ",".join(
                    continuity.established_pod_metric_loss_pods
                    or continuity.timed_out_new_pods
                    or continuity.missing_metric_pods
                )
                raise ObservationError(f"{continuity.status}: {detail}")
            pressure = self.estimator.update(observation)
            active = enabled and now - self.started >= c.runtime.warmup_seconds
            result = self.process_state(inventory, pressure, now, active)
            record.update(result)
            record["sample_valid"] = True
            decision = result["decision"]
            # An acknowledged write must become visible before any subsequent write.
            if self.pending_target is not None:
                if inventory.deployment.desired != self.pending_target:
                    if inventory.deployment.resource_version != self.pending_source_resource_version:
                        decision = self.guards.hold(inventory.deployment, "external_replica_change")
                        self.pending_target = None
                        self.pending_source_resource_version = None
                    else:
                        decision = self.guards.hold(inventory.deployment, "awaiting_previous_scale_visibility")
                else:
                    self.pending_target = None
                    self.pending_source_resource_version = None
            record["decision"] = decision
            actuation = ActuationResult(False, decision.target_replicas, "no_action")
            if decision.action != "hold":
                if self.lease:
                    self.lease.renew(self.wall_clock())
                if self.clock() - now > c.runtime.max_observation_seconds:
                    raise ObservationError("observation expired before actuation")
                actuation = self.actuator.scale(inventory.deployment, decision.target_replicas)
                if actuation.applied:
                    self.pending_target = decision.target_replicas
                    self.pending_source_resource_version = inventory.deployment.resource_version
            record["actuation"] = actuation
            record["below_since_monotonic"] = self.guards.dwell.since
            if not pressure.telemetry_complete:
                health = "degraded"
            elif not result["history_ready"] or not active:
                health = "warming_up"
            else:
                health = "ready"
            record.update(health=health, reason=decision.reason)
        except (ObservationError, ActuationError) as exc:
            self.invalidate()
            record.update(health="degraded", reason="actuation_error" if isinstance(exc, ActuationError) else "observation_error",
                          error={"type": type(exc).__name__, "message": str(exc)}, below_since_monotonic=None)
            # A recommendation is not an applied action, especially after an uncertain write.
            record["actuation"] = ActuationResult(False, 0, "error_outcome_requires_reobservation")
        return record
