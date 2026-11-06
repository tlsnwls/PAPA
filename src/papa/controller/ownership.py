"""Exclusive per-target Lease for active PAPA processes; dry-run needs no Lease."""

import uuid
from datetime import datetime, timezone
from urllib.parse import quote

from papa.errors import ObservationError
from papa.telemetry.http import HttpError


class TargetLease:
    def __init__(self, client, target, duration_seconds=90):
        self.client, self.target = client, target
        self.holder = str(uuid.uuid4())
        self.duration = duration_seconds
        self.name = client.lease_name(target)
        self.collection = f"/apis/coordination.k8s.io/v1/namespaces/{quote(target.namespace, safe='')}/leases"
        self.path = self.collection + "/" + self.name

    def renew(self, epoch):
        now = datetime.fromtimestamp(epoch, timezone.utc).isoformat(timespec="microseconds").replace("+00:00", "Z")
        try:
            lease = self.client.request("GET", self.path)
        except HttpError as exc:
            if exc.status != 404:
                raise
            lease = None
        if lease is None:
            self.client.request("POST", self.collection, {"apiVersion": "coordination.k8s.io/v1", "kind": "Lease",
                                "metadata": {"name": self.name, "namespace": self.target.namespace},
                                "spec": {"holderIdentity": self.holder, "leaseDurationSeconds": self.duration,
                                         "acquireTime": now, "renewTime": now, "leaseTransitions": 0}})
            return
        s = lease.get("spec", {})
        holder = s.get("holderIdentity")
        if holder and holder != self.holder:
            stamp = s.get("renewTime") or s.get("acquireTime")
            if stamp is None:
                raise ObservationError("target Lease has another holder without an expiry timestamp")
            try:
                parsed = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
                if parsed.tzinfo is None:
                    raise ValueError("missing timezone")
                renewed = parsed.timestamp()
                duration = s.get("leaseDurationSeconds", self.duration)
                if type(duration) is not int or duration <= 0:
                    raise ValueError("invalid duration")
            except (ValueError, TypeError, AttributeError):
                raise ObservationError("malformed target Lease expiry") from None
            if epoch <= renewed + duration:
                raise ObservationError("target Lease is held by another controller")
        if holder != self.holder:
            s["acquireTime"] = now
            s["leaseTransitions"] = int(s.get("leaseTransitions", 0)) + 1
        s.update(holderIdentity=self.holder, leaseDurationSeconds=self.duration, renewTime=now)
        lease["spec"] = s
        self.client.request("PUT", self.path, lease)

    def release(self):
        try:
            lease = self.client.request("GET", self.path)
            if lease.get("spec", {}).get("holderIdentity") == self.holder:
                lease["spec"]["holderIdentity"] = ""
                self.client.request("PUT", self.path, lease)
        except ObservationError:
            # No force delete: lease expiry handles termination during an outage.
            pass
