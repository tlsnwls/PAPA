"""Kubernetes REST adapter: kubeconfig certificate/token or ServiceAccount auth.

API and credential formats: docs/sources.md. This module never shells out.
"""

from __future__ import annotations

import base64
import hashlib
import math
import os
import re
import ssl
import tempfile
from decimal import Decimal, InvalidOperation
from pathlib import Path
from urllib.parse import quote, urlencode, urlsplit

import yaml

from papa.config import UniqueLoader
from papa.domain.deployment import DeploymentSnapshot, Inventory, PodIdentity
from papa.errors import ConfigError, ObservationError
from papa.telemetry.http import JsonTransport


def cpu_quantity(value):
    if value is None:
        return None
    text = str(value)
    factor = {"m": Decimal("0.001"), "u": Decimal("0.000001"), "n": Decimal("0.000000001")}
    try:
        amount = Decimal(text[:-1]) * factor[text[-1]] if text[-1:] in factor else Decimal(text)
        if not amount.is_finite() or amount < 0:
            raise ValueError
        result = float(amount)
        if not math.isfinite(result):
            raise ValueError
        return result
    except (InvalidOperation, ValueError):
        raise ObservationError("invalid Kubernetes CPU quantity") from None


def selector_string(selector):
    terms = [f"{key}={value}" for key, value in sorted(selector.get("matchLabels", {}).items())]
    for expr in selector.get("matchExpressions", []):
        key, op, values = expr["key"], expr["operator"], expr.get("values", [])
        if op in {"In", "NotIn"}:
            terms.append(f"{key} {'in' if op == 'In' else 'notin'} ({','.join(values)})")
        elif op in {"Exists", "DoesNotExist"}:
            terms.append(key if op == "Exists" else f"!{key}")
        else:
            raise ObservationError("unsupported Deployment label selector")
    if not terms:
        raise ObservationError("refusing empty Deployment selector")
    return ",".join(terms)


def _owner(obj, kind, uid):
    return any(o.get("kind") == kind and o.get("uid") == uid and o.get("controller") is True
               for o in obj.get("metadata", {}).get("ownerReferences", []))


class KubernetesClient:
    def __init__(self, transport, temporary=None):
        self.transport, self.temporary = transport, temporary

    @classmethod
    def from_config(cls, config):
        temp = tempfile.TemporaryDirectory(prefix="papa-auth-")
        try:
            context = ssl.create_default_context()
            token_reader = None
            use_incluster = config.auth == "incluster" or (config.auth == "auto" and not config.kubeconfig and "KUBERNETES_SERVICE_HOST" in os.environ)
            if use_incluster:
                host = os.environ.get("KUBERNETES_SERVICE_HOST")
                if not host:
                    raise ConfigError("KUBERNETES_SERVICE_HOST is missing")
                if ":" in host and not host.startswith("["):
                    host = f"[{host}]"
                server = f"https://{host}:{os.environ.get('KUBERNETES_SERVICE_PORT_HTTPS', '443')}"
                root = Path("/var/run/secrets/kubernetes.io/serviceaccount")
                context.load_verify_locations(cafile=str(root / "ca.crt"))
                token_reader = (root / "token").read_text
            else:
                path = config.kubeconfig or os.environ.get("KUBECONFIG", str(Path.home() / ".kube/config"))
                if os.pathsep in path:
                    raise ConfigError("multiple KUBECONFIG files are unsupported; provide one merged kubeconfig")
                path = Path(path).expanduser().resolve()
                data = yaml.load(path.read_text(), Loader=UniqueLoader)
                context_name = config.context or data.get("current-context")
                ctx = next((x["context"] for x in data.get("contexts", []) if x["name"] == context_name), None)
                if ctx is None:
                    raise ConfigError("kubeconfig context was not found")
                cluster = next(x["cluster"] for x in data["clusters"] if x["name"] == ctx["cluster"])
                user = next((x["user"] for x in data.get("users", []) if x["name"] == ctx.get("user")), {})
                if cluster.get("insecure-skip-tls-verify") or cluster.get("tls-server-name") or cluster.get("proxy-url"):
                    raise ConfigError("insecure TLS, tls-server-name and kubeconfig proxy-url are unsupported")
                if any(k in user for k in ("exec", "auth-provider", "username", "password")):
                    raise ConfigError("use a certificate/token kubeconfig or in-cluster ServiceAccount; exec/auth-provider/basic auth is unsupported")
                server = cluster["server"]

                def material(field, item):
                    if field + "-data" in item:
                        p = Path(temp.name) / field
                        p.write_bytes(base64.b64decode(item[field + "-data"], validate=True))
                        p.chmod(0o600)
                        return str(p)
                    if field in item:
                        p = Path(item[field]).expanduser()
                        return str(p if p.is_absolute() else path.parent / p)
                    return None

                ca = material("certificate-authority", cluster)
                if ca:
                    context.load_verify_locations(cafile=ca)
                cert, key = material("client-certificate", user), material("client-key", user)
                if bool(cert) != bool(key):
                    raise ConfigError("kubeconfig requires both client certificate and key")
                if cert:
                    context.load_cert_chain(cert, key)
                if "tokenFile" in user:
                    token_path = Path(user["tokenFile"]).expanduser()
                    token_reader = (token_path if token_path.is_absolute() else path.parent / token_path).read_text
                elif "token" in user:
                    token = user["token"]
                    token_reader = lambda: token
                if not cert and not token_reader:
                    raise ConfigError("kubeconfig has no client certificate or bearer token")
            u = urlsplit(server)
            if u.scheme != "https" or not u.hostname or u.username or u.password or u.query or u.fragment:
                raise ConfigError("Kubernetes server must be HTTPS with no embedded credentials/query")
            return cls(JsonTransport(server, config.timeout_seconds, context, token_reader), temp)
        except ConfigError:
            temp.cleanup()
            raise
        except Exception as exc:
            temp.cleanup()
            raise ConfigError(f"Kubernetes authentication configuration failed: {type(exc).__name__}") from None

    def close(self):
        if self.temporary:
            self.temporary.cleanup()

    def request(self, method, path, body=None):
        return self.transport.request(method, path, body)

    def list_all(self, path, selector=None):
        items, continuation = [], None
        for _ in range(100):
            params = {"limit": 500}
            if selector:
                params["labelSelector"] = selector
            if continuation:
                params["continue"] = continuation
            page = self.request("GET", path + "?" + urlencode(params))
            items.extend(page.get("items", []))
            continuation = page.get("metadata", {}).get("continue")
            if not continuation:
                return items
        raise ObservationError("Kubernetes pagination limit exceeded")

    @staticmethod
    def deployment_path(target):
        return f"/apis/apps/v1/namespaces/{quote(target.namespace, safe='')}/deployments/{quote(target.deployment, safe='')}"

    def inventory(self, target):
        dep = self.request("GET", self.deployment_path(target))
        meta, spec, status = dep["metadata"], dep["spec"], dep.get("status", {})
        if meta.get("deletionTimestamp"):
            raise ObservationError("target Deployment is terminating")
        if target.container not in {c["name"] for c in spec["template"]["spec"]["containers"]}:
            raise ObservationError("configured target container absent from Deployment")
        snapshot = DeploymentSnapshot(target.namespace, target.deployment, meta["uid"], meta["resourceVersion"],
                                      int(spec.get("replicas", 1)), int(status.get("replicas", 0)),
                                      int(status.get("readyReplicas", 0)), int(status.get("availableReplicas", 0)),
                                      int(status.get("updatedReplicas", 0)), int(meta.get("generation", 1)),
                                      int(status.get("observedGeneration", 0)), bool(spec.get("paused", False)))
        ns = quote(target.namespace, safe="")
        selector = selector_string(spec["selector"])
        replica_sets = self.list_all(f"/apis/apps/v1/namespaces/{ns}/replicasets", selector)
        owned_rs = {r["metadata"]["uid"] for r in replica_sets if _owner(r, "Deployment", snapshot.uid)}
        pods, owned_count, terminating = [], 0, False
        for p in self.list_all(f"/api/v1/namespaces/{ns}/pods", selector):
            if not any(_owner(p, "ReplicaSet", uid) for uid in owned_rs):
                continue
            if p["metadata"].get("deletionTimestamp"):
                terminating = True
                continue
            owned_count += 1
            cs = next((s for s in p.get("status", {}).get("containerStatuses", []) if s["name"] == target.container), None)
            if p.get("status", {}).get("phase") != "Running" or cs is None or "running" not in cs.get("state", {}):
                continue
            container = next((c for c in p["spec"]["containers"] if c["name"] == target.container), None)
            if container is None or not cs.get("containerID"):
                continue
            resources = container.get("resources", {})
            # Whole-Pod readiness (including proxies) is enforced via Deployment status for downscale.
            pods.append(PodIdentity(p["metadata"]["name"], p["metadata"]["uid"], cs["containerID"],
                                    bool(cs.get("ready")), cpu_quantity(resources.get("requests", {}).get("cpu")),
                                    cpu_quantity(resources.get("limits", {}).get("cpu"))))
        pods.sort(key=lambda p: p.name)
        if not pods:
            raise ObservationError("no Running target containers owned by this Deployment")
        return Inventory(snapshot, tuple(pods), not terminating and owned_count == len(pods) == snapshot.current)

    def assert_no_hpa(self, target):
        ns = quote(target.namespace, safe="")
        items = self.list_all(f"/apis/autoscaling/v2/namespaces/{ns}/horizontalpodautoscalers")
        for item in items:
            ref = item.get("spec", {}).get("scaleTargetRef", {})
            if ref.get("kind") == "Deployment" and ref.get("name") == target.deployment:
                raise ObservationError("an HPA already targets this Deployment")

    @staticmethod
    def lease_name(target):
        prefix = re.sub("[^a-z0-9-]", "-", target.deployment)[:40].strip("-")
        suffix = hashlib.sha256(f"{target.namespace}/{target.deployment}".encode()).hexdigest()[:12]
        return f"papa-{prefix}-{suffix}"
