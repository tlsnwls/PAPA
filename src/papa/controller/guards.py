"""Shared bounded-step control law. Policies supply signals, never API actions."""

from papa.domain.decision import ScalingDecision
from papa.controller.dwell import DownscaleDwell


class DecisionGuards:
    def __init__(self, scaling):
        self.scaling = scaling
        self.dwell = DownscaleDwell(scaling.downscale_stabilization_seconds)

    def hold(self, deployment, reason):
        self.dwell.reset()
        n = deployment.desired
        return ScalingDecision("hold", n, n, reason)

    def decide(self, inventory, pressure, signal, now, enabled=True, history_ready=True):
        d, s = inventory.deployment, self.scaling
        if not enabled:
            return self.hold(d, "actuation_disabled")
        if not pressure.telemetry_complete:
            return self.hold(d, "telemetry_incomplete")
        if d.paused:
            return self.hold(d, "deployment_paused")
        if d.desired != d.current:
            return self.hold(d, "replica_transition_inflight")
        if d.observed_generation < d.generation or d.updated != d.current:
            return self.hold(d, "rollout_inflight")
        if not inventory.population_settled:
            return self.hold(d, "pod_population_unsettled")
        if not s.min_replicas <= d.desired <= s.max_replicas:
            return self.hold(d, "replicas_outside_configured_bounds")
        if not history_ready:
            return self.hold(d, "history_not_ready")
        if signal.up and d.desired < s.max_replicas:
            self.dwell.reset()
            return ScalingDecision("scale_up", d.desired, min(s.max_replicas, d.desired + s.scale_up_step), "threshold_crossed")
        # Match Stage 7: at max replicas, current PSI still governs downscale.
        down_eligible = d.desired == d.current == d.ready and d.available >= d.ready
        if self.dwell.update(now, signal.down and down_eligible):
            if d.desired > s.min_replicas:
                self.dwell.reset()
                return ScalingDecision("scale_down", d.desired, max(s.min_replicas, d.desired - s.scale_down_step), "below_threshold_stabilized")
        if not down_eligible:
            reason = "readiness_degraded"
        elif signal.down and d.desired > s.min_replicas:
            reason = "below_threshold_stabilizing"
        else:
            reason = "at_replica_bound" if signal.up or signal.down else "no_signal"
        return ScalingDecision("hold", d.desired, d.desired, reason)

