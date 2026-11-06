"""Monotonic fixed grid, no catch-up burst after a slow tick."""

import math
import time
from dataclasses import dataclass


@dataclass(frozen=True)
class Tick:
    index: int
    monotonic_time: float
    epoch: float
    lag_seconds: float
    skipped: int


class FixedCadenceScheduler:
    def __init__(self, cadence, clock=time.monotonic, wall_clock=time.time):
        if cadence <= 0:
            raise ValueError("cadence must be positive")
        self.cadence, self.clock, self.wall_clock = cadence, clock, wall_clock

    def ticks(self, stop):
        origin, index = self.clock(), 0
        while not stop.is_set():
            deadline = origin + index * self.cadence
            if stop.wait(max(0.0, deadline - self.clock())):
                return
            now = self.clock()
            skipped = max(0, int((now - deadline) // self.cadence))
            index += skipped
            yield Tick(index, now, self.wall_clock(), now - (origin + index * self.cadence), skipped)
            now = self.clock()
            # A deadline reached exactly after a tick may execute; past deadlines skip.
            index = max(index + 1, math.ceil((now - origin) / self.cadence))

