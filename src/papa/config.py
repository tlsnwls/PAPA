"""Strict YAML configuration. Relative paths resolve against the YAML file."""

from __future__ import annotations

import dataclasses
import math
import re
from pathlib import Path
from urllib.parse import urlsplit

import yaml

from papa.errors import ConfigError


class UniqueLoader(yaml.SafeLoader):
    pass


def _mapping(loader, node, deep=False):
    result = {}
    for key_node, value_node in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in result:
            raise ConfigError(f"duplicate YAML key: {key}")
        result[key] = loader.construct_object(value_node, deep=deep)
    return result


UniqueLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


@dataclasses.dataclass(frozen=True)
class TargetConfig:
    namespace: str
    deployment: str
    container: str


@dataclasses.dataclass(frozen=True)
class KubernetesConfig:
    auth: str = "auto"
    kubeconfig: str | None = None
    context: str | None = None
    timeout_seconds: float = 5.0


@dataclasses.dataclass(frozen=True)
class TelemetryConfig:
    prometheus_url: str
    timeout_seconds: float = 5.0
    window_seconds: int = 60
    max_sample_age_seconds: float = 30.0
    observation_retry_attempts: int = 1
    observation_retry_delay_seconds: float = 0.0
    mode: str = "runtime"
    metric_labels: dict[str, str] = dataclasses.field(default_factory=dict)
    bearer_token_file: str | None = None
    ca_file: str | None = None


@dataclasses.dataclass(frozen=True)
class PressureConfig:
    ema_half_life_seconds: float = 40.0


@dataclasses.dataclass(frozen=True)
class PredictionConfig:
    model_path: str | None = None


@dataclasses.dataclass(frozen=True)
class PolicyConfig:
    type: str = "papa"
    pressure_threshold: float = 0.20
    cpu_target_utilization: float = 0.80


@dataclasses.dataclass(frozen=True)
class ScalingConfig:
    min_replicas: int = 1
    max_replicas: int = 4
    scale_up_step: int = 1
    scale_down_step: int = 1
    downscale_stabilization_seconds: float = 300.0


@dataclasses.dataclass(frozen=True)
class RuntimeConfig:
    cadence_seconds: float = 20.0
    max_gap_seconds: float = 30.0
    max_observation_seconds: float = 15.0
    max_held_history_steps: int = 3
    new_pod_settling_seconds: float = 60.0
    warmup_seconds: float = 0.0
    dry_run: bool = True
    status_file: str = "./papa-status.json"
    health_host: str = "127.0.0.1"
    health_port: int = 8080


@dataclasses.dataclass(frozen=True)
class Config:
    target: TargetConfig
    kubernetes: KubernetesConfig
    telemetry: TelemetryConfig
    pressure: PressureConfig
    prediction: PredictionConfig
    policy: PolicyConfig
    scaling: ScalingConfig
    runtime: RuntimeConfig

    @property
    def required_signals(self) -> frozenset[str]:
        if self.telemetry.mode == "matched-experiment":
            return frozenset({"cpu", "psi", "throttle"})
        return {"cpu_matched": frozenset({"cpu"}),
                "psi_reactive": frozenset({"psi"}),
                "papa": frozenset({"psi", "throttle"})}[self.policy.type]


def _section(cls, value):
    if not isinstance(value, dict):
        raise ConfigError(f"{cls.__name__} must be a mapping")
    fields = {f.name for f in dataclasses.fields(cls)}
    if set(value) - fields:
        raise ConfigError(f"unknown {cls.__name__} fields: {sorted(set(value) - fields)}")
    try:
        return cls(**value)
    except TypeError as exc:
        raise ConfigError(str(exc)) from exc


def _number(value, name, minimum=0, integer=False, strict=False):
    types = (int,) if integer else (int, float)
    if isinstance(value, bool) or not isinstance(value, types) or not math.isfinite(value):
        raise ConfigError(f"{name} must be a finite {'integer' if integer else 'number'}")
    if value < minimum or (strict and value == minimum):
        raise ConfigError(f"{name} is out of range")


def load_config(path: str | Path) -> Config:
    path = Path(path).resolve()
    try:
        raw = path.read_bytes()
        data = yaml.load(raw, Loader=UniqueLoader)
    except (OSError, yaml.YAMLError) as exc:
        raise ConfigError(f"cannot read configuration: {type(exc).__name__}") from exc
    if not isinstance(data, dict) or type(data.get("schema_version")) is not int or data.get("schema_version") != 1:
        raise ConfigError("schema_version must be 1")
    sections = {"target": TargetConfig, "kubernetes": KubernetesConfig,
                "telemetry": TelemetryConfig, "pressure": PressureConfig,
                "prediction": PredictionConfig, "policy": PolicyConfig,
                "scaling": ScalingConfig, "runtime": RuntimeConfig}
    if set(data) - set(sections) - {"schema_version"}:
        raise ConfigError("unknown top-level configuration field")
    values = {name: _section(cls, data.get(name, {})) for name, cls in sections.items()}
    c = Config(**values)
    for name, val in dataclasses.asdict(c.target).items():
        if not isinstance(val, str) or len(val) > 253 or not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", val):
            raise ConfigError(f"invalid target.{name}")
    if c.kubernetes.auth not in {"auto", "incluster", "kubeconfig"}:
        raise ConfigError("kubernetes.auth must be auto, incluster or kubeconfig")
    if c.kubernetes.context is not None and (not isinstance(c.kubernetes.context, str) or not c.kubernetes.context):
        raise ConfigError("kubernetes.context must be a nonempty string")
    if c.telemetry.mode not in {"runtime", "matched-experiment"}:
        raise ConfigError("invalid telemetry.mode")
    if c.policy.type not in {"papa", "psi_reactive", "cpu_matched"}:
        raise ConfigError("invalid policy.type")
    if "psi" in c.required_signals and c.pressure.ema_half_life_seconds != 40:
        raise ConfigError("schema v1 PSI feature requires ema_half_life_seconds=40")
    if not isinstance(c.telemetry.prometheus_url, str):
        raise ConfigError("prometheus_url must be a URL")
    u = urlsplit(c.telemetry.prometheus_url)
    if u.scheme not in {"http", "https"} or not u.hostname or u.username or u.password or u.query or u.fragment:
        raise ConfigError("prometheus_url must be HTTP(S), without credentials/query/fragment")
    for section in (c.kubernetes, c.telemetry, c.pressure, c.scaling, c.runtime):
        for f in dataclasses.fields(section):
            if f.name.endswith("seconds"):
                _number(getattr(section, f.name), f.name)
    for name in ("min_replicas", "max_replicas", "scale_up_step", "scale_down_step"):
        _number(getattr(c.scaling, name), name, 1, integer=True)
    if c.scaling.min_replicas > c.scaling.max_replicas:
        raise ConfigError("min_replicas exceeds max_replicas")
    for name, value in [("cadence", c.runtime.cadence_seconds), ("half_life", c.pressure.ema_half_life_seconds),
                        ("query timeout", c.telemetry.timeout_seconds), ("API timeout", c.kubernetes.timeout_seconds),
                        ("freshness", c.telemetry.max_sample_age_seconds), ("observation budget", c.runtime.max_observation_seconds)]:
        _number(value, name, strict=True)
    if c.runtime.new_pod_settling_seconds < c.runtime.cadence_seconds:
        raise ConfigError("new_pod_settling_seconds must cover at least one controller cadence")
    _number(c.telemetry.window_seconds, "window_seconds", 1, integer=True)
    _number(c.telemetry.observation_retry_attempts, "observation_retry_attempts", 1, integer=True)
    _number(c.telemetry.observation_retry_delay_seconds, "observation_retry_delay_seconds")
    if c.telemetry.observation_retry_attempts > 1 and c.telemetry.observation_retry_delay_seconds <= 0:
        raise ConfigError("observation_retry_delay_seconds must be positive when retries are enabled")
    retry_wait = (c.telemetry.observation_retry_attempts - 1) * c.telemetry.observation_retry_delay_seconds
    if retry_wait >= c.runtime.max_observation_seconds:
        raise ConfigError("telemetry retry wait must fit within max_observation_seconds")
    _number(c.policy.pressure_threshold, "pressure_threshold", strict=True)
    _number(c.policy.cpu_target_utilization, "cpu_target_utilization", strict=True)
    if c.runtime.max_gap_seconds <= c.runtime.cadence_seconds:
        raise ConfigError("max_gap_seconds must exceed cadence_seconds")
    if c.runtime.max_observation_seconds >= c.runtime.cadence_seconds:
        raise ConfigError("max_observation_seconds must be below cadence_seconds")
    if type(c.runtime.dry_run) is not bool:
        raise ConfigError("dry_run must be a YAML boolean")
    _number(c.runtime.health_port, "health_port", 0, integer=True)
    _number(c.runtime.max_held_history_steps, "max_held_history_steps", 0, integer=True)
    if c.runtime.health_port > 65535 or not isinstance(c.runtime.health_host, str):
        raise ConfigError("invalid health listener")
    labels = c.telemetry.metric_labels
    if not isinstance(labels, dict) or any(not isinstance(k, str) or not re.fullmatch(r"[a-zA-Z_][a-zA-Z0-9_]*", k) or not isinstance(v, str) for k, v in labels.items()):
        raise ConfigError("metric_labels must contain valid label names and string values")
    if set(labels) & {"namespace", "pod", "container", "__name__"}:
        raise ConfigError("metric_labels cannot override target labels")
    for section_name, fields in {"prediction": ["model_path"], "telemetry": ["bearer_token_file", "ca_file"],
                                "kubernetes": ["kubeconfig"], "runtime": ["status_file"]}.items():
        section = getattr(c, section_name)
        changes = {}
        for key in fields:
            value = getattr(section, key)
            if value is not None:
                if not isinstance(value, str) or not value:
                    raise ConfigError(f"{section_name}.{key} must be a nonempty path")
                p = Path(value).expanduser()
                changes[key] = str((path.parent / p).resolve() if not p.is_absolute() else p)
        c = dataclasses.replace(c, **{section_name: dataclasses.replace(section, **changes)})
    if c.policy.type == "papa" and not c.prediction.model_path:
        raise ConfigError("papa requires model_path")
    return c
