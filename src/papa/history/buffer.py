"""Time-major feature history; missing full observations break temporal validity."""

import math
from collections import deque


class FeatureHistory:
    def __init__(self, steps: int, features: int = 2, max_held_steps: int = 3):
        if steps < 1 or features < 1:
            raise ValueError("history dimensions must be positive")
        self.steps, self.features = steps, features
        self.rows = deque(maxlen=steps)
        self.last_complete: tuple[float, ...] | None = None
        self.max_held_steps = max_held_steps
        self.held_steps = 0

    def append(self, values, complete: bool) -> str:
        if len(values) != self.features or any(not math.isfinite(v) for v in values):
            raise ValueError("invalid history feature vector")
        if complete:
            row = tuple(values)
            self.last_complete = row
            source = "complete"
            self.held_steps = 0
        elif self.last_complete is not None:
            self.held_steps += 1
            if self.held_steps > self.max_held_steps:
                self.clear()
                return "incomplete_history_expired"
            row = self.last_complete
            source = "hold_last_complete"
        else:
            # Do not let a partial initial population establish the model history.
            return "waiting_first_complete"
        self.rows.append(row)
        return source

    @property
    def ready(self) -> bool:
        return len(self.rows) == self.steps

    def clear(self):
        self.rows.clear()
        self.last_complete = None
        self.held_steps = 0
