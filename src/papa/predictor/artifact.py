"""Non-executable model format with explicit temporal and preprocessing contract."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path

from papa.errors import ConfigError

FEATURES = ("psi_ema_max_hl40", "throttle_mean")


@dataclass(frozen=True)
class RidgeArtifact:
    history_steps: int
    cadence_seconds: float
    horizon_seconds: float
    ema_half_life_seconds: float
    metric_window_seconds: int
    normalization_mean: tuple[float, ...]
    normalization_std: tuple[float, ...]
    coefficients: tuple[float, ...]
    intercept: float


def _object(pairs):
    value = {}
    for k, v in pairs:
        if k in value:
            raise ConfigError(f"duplicate model key: {k}")
        value[k] = v
    return value


def load_artifact(path) -> RidgeArtifact:
    raw = Path(path).read_bytes()
    try:
        a = json.loads(raw, object_pairs_hook=_object)
        if a["schema_version"] != 1 or a["model_type"] != "ridge-normalized-linear":
            raise ConfigError("unsupported model format")
        if tuple(a["features"]) != FEATURES or a["flatten_order"] != "time-major-feature-minor":
            raise ConfigError("feature order or flatten order mismatch")
        n = a["history_steps"]
        if type(n) is not int or not 1 <= n <= 10000:
            raise ConfigError("invalid model history_steps")
        mean, std, coef = (tuple(a[k]) for k in ("normalization_mean", "normalization_std", "coefficients"))
        if len(mean) != 2 or len(std) != 2 or len(coef) != n * 2:
            raise ConfigError("model dimension mismatch")
        numbers = mean + std + coef + (a["intercept"], a["cadence_seconds"], a["horizon_seconds"], a["ema_half_life_seconds"], a["metric_window_seconds"])
        if any(type(x) not in (int, float) or not math.isfinite(x) for x in numbers):
            raise ConfigError("model contains non-finite/non-numeric values")
        if min(std) <= 0 or min(a["cadence_seconds"], a["horizon_seconds"], a["ema_half_life_seconds"], a["metric_window_seconds"]) <= 0:
            raise ConfigError("model scales must be positive")
        # Feature names encode the EMA; this schema intentionally supports that contract only.
        if a["ema_half_life_seconds"] != 40:
            raise ConfigError("psi_ema_max_hl40 requires a 40-second half-life")
        return RidgeArtifact(n, a["cadence_seconds"], a["horizon_seconds"], a["ema_half_life_seconds"],
                             a["metric_window_seconds"], mean, std, coef, a["intercept"])
    except (KeyError, TypeError, json.JSONDecodeError) as exc:
        raise ConfigError(f"malformed model: {type(exc).__name__}") from exc


def validate_model_config(model, config):
    expected = [(model.cadence_seconds, config.runtime.cadence_seconds, "cadence"),
                (model.ema_half_life_seconds, config.pressure.ema_half_life_seconds, "EMA half-life"),
                (model.metric_window_seconds, config.telemetry.window_seconds, "metric window")]
    for trained, configured, name in expected:
        if trained != configured:
            raise ConfigError(f"model {name} mismatch: model={trained}, config={configured}")
