"""JSON Lines audit stream and atomic status snapshot."""

import dataclasses
import json
import os
import sys
import tempfile
from pathlib import Path


def serializable(value):
    if dataclasses.is_dataclass(value):
        return {k: serializable(v) for k, v in dataclasses.asdict(value).items()}
    if isinstance(value, dict):
        return {k: serializable(v) for k, v in value.items()}
    if isinstance(value, (tuple, list, set, frozenset)):
        return [serializable(v) for v in value]
    return value


def emit(record, stream=None):
    stream = stream or sys.stdout
    stream.write(json.dumps(serializable(record), ensure_ascii=False, allow_nan=False, separators=(",", ":")) + "\n")
    stream.flush()


def atomic_status(path, record):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".papa-status-", dir=path.parent)
    try:
        with os.fdopen(fd, "w") as f:
            json.dump(serializable(record), f, allow_nan=False)
            f.write("\n")
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.unlink(tmp)

