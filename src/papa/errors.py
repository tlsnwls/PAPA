"""Recoverable external failures are distinct from invalid configuration."""


class ConfigError(ValueError):
    pass


class ObservationError(RuntimeError):
    pass


class ActuationError(RuntimeError):
    pass


class ConflictError(ActuationError):
    pass

