from papa.domain.decision import ActuationResult


class DryRunActuator:
    """No writes, no simulated replicas: recommendations use real observations."""

    def scale(self, snapshot, target_replicas):
        return ActuationResult(False, target_replicas, "dry_run")

