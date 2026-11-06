"""Render a self-contained controller install for one existing target namespace."""

import dataclasses
from pathlib import Path

import yaml

from papa.errors import ConfigError
from papa.telemetry.kubernetes import KubernetesClient


def render_manifests(config, image, output):
    if not image or any(ch.isspace() for ch in image):
        raise ConfigError("image must be a nonempty container image reference")
    if config.telemetry.ca_file or config.telemetry.bearer_token_file:
        raise ConfigError("rendering external Prometheus credentials requires an explicit Secret mount; see docs/bookinfo.md")
    name = KubernetesClient.lease_name(config.target)
    ns = config.target.namespace
    labels = {"app.kubernetes.io/name": "papa-controller", "app.kubernetes.io/instance": name}
    metadata = {"name": name, "namespace": ns, "labels": labels}
    data = dataclasses.asdict(config)
    data["schema_version"] = 1
    data["kubernetes"].update(auth="incluster", kubeconfig=None, context=None)
    data["runtime"].update(status_file="/tmp/papa-status.json", health_host="0.0.0.0", health_port=8080)
    model_text = None
    if config.policy.type == "papa":
        model_text = Path(config.prediction.model_path).read_text()
        data["prediction"]["model_path"] = "/etc/papa/model.json"
    else:
        data["prediction"] = {"model_path": None}
    config_text = yaml.safe_dump(data, sort_keys=False)
    config_data = {"config.yaml": config_text}
    if model_text:
        config_data["model.json"] = model_text
    rules = [
        {"apiGroups": [""], "resources": ["pods"], "verbs": ["list"]},
        {"apiGroups": ["apps"], "resources": ["replicasets"], "verbs": ["list"]},
        {"apiGroups": ["apps"], "resources": ["deployments"], "resourceNames": [config.target.deployment], "verbs": ["get"]},
        {"apiGroups": ["autoscaling"], "resources": ["horizontalpodautoscalers"], "verbs": ["list"]},
    ]
    if not config.runtime.dry_run:
        rules.extend([
            {"apiGroups": ["apps"], "resources": ["deployments/scale"], "resourceNames": [config.target.deployment], "verbs": ["get", "update"]},
            {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"], "resourceNames": [name], "verbs": ["get", "update"]},
            {"apiGroups": ["coordination.k8s.io"], "resources": ["leases"], "verbs": ["create"]},
        ])
    docs = [
        {"apiVersion": "v1", "kind": "ServiceAccount", "metadata": metadata},
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "Role", "metadata": metadata, "rules": rules},
        {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "RoleBinding", "metadata": metadata,
         "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": name},
         "subjects": [{"kind": "ServiceAccount", "name": name, "namespace": ns}]},
        {"apiVersion": "v1", "kind": "ConfigMap", "metadata": metadata, "data": config_data},
        {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": metadata,
         "spec": {"replicas": 1, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": labels},
                  "template": {"metadata": {"labels": labels, "annotations": {"sidecar.istio.io/inject": "false"}},
                               "spec": {"serviceAccountName": name, "terminationGracePeriodSeconds": 40,
                                        "securityContext": {"runAsNonRoot": True, "runAsUser": 10001, "runAsGroup": 10001, "fsGroup": 10001},
                                        "containers": [{"name": "controller", "image": image, "imagePullPolicy": "IfNotPresent",
                                                        "args": ["run", "--config", "/etc/papa/config.yaml"],
                                                        "resources": {"requests": {"cpu": "100m", "memory": "64Mi"}, "limits": {"cpu": "500m", "memory": "192Mi"}},
                                                        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
                                                        "ports": [{"name": "health", "containerPort": 8080}],
                                                        "livenessProbe": {"httpGet": {"path": "/healthz", "port": "health"}, "initialDelaySeconds": 10, "periodSeconds": 20},
                                                        "readinessProbe": {"httpGet": {"path": "/readyz", "port": "health"}, "periodSeconds": 10},
                                                        "volumeMounts": [{"name": "config", "mountPath": "/etc/papa", "readOnly": True}, {"name": "tmp", "mountPath": "/tmp"}]}],
                                        "volumes": [{"name": "config", "configMap": {"name": name}}, {"name": "tmp", "emptyDir": {}}]}}}},
    ]
    output = Path(output)
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(yaml.safe_dump_all(docs, sort_keys=False))
