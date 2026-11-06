"""Optimistic concurrency: never retry a scale write using stale observations."""

from papa.domain.decision import ActuationResult
from papa.errors import ActuationError, ConflictError, ObservationError
from papa.telemetry.http import HttpError


class KubernetesActuator:
    def __init__(self, client, target):
        self.client, self.target = client, target

    def scale(self, snapshot, target_replicas):
        if (snapshot.namespace, snapshot.name) != (self.target.namespace, self.target.deployment):
            raise ActuationError("scale target identity mismatch")
        path = self.client.deployment_path(self.target) + "/scale"
        try:
            current = self.client.request("GET", path)
            meta = current["metadata"]
            if (meta.get("uid") != snapshot.uid or meta.get("resourceVersion") != snapshot.resource_version
                    or current["spec"]["replicas"] != snapshot.desired):
                raise ConflictError("Deployment changed after observation; recompute next tick")
            body = {"apiVersion": "autoscaling/v1", "kind": "Scale",
                    "metadata": {"name": snapshot.name, "namespace": snapshot.namespace,
                                 "uid": snapshot.uid, "resourceVersion": meta["resourceVersion"]},
                    "spec": {"replicas": target_replicas}}
            self.client.request("PUT", path, body)
        except HttpError as exc:
            if exc.status == 409:
                raise ConflictError("scale resourceVersion conflict; recompute next tick") from None
            raise ActuationError(f"scale API returned HTTP {exc.status}; outcome may require re-observation") from None
        except ObservationError as exc:
            raise ActuationError(f"scale transport failed ({type(exc).__name__}); re-observe before another write") from None
        except (KeyError, TypeError, ValueError) as exc:
            raise ActuationError(f"malformed scale response ({type(exc).__name__}); re-observe before another write") from None
        return ActuationResult(True, target_replicas, "scale_subresource_updated")
