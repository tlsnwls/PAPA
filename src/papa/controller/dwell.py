"""A continuous low-state interval measured in monotonic seconds."""


class DownscaleDwell:
    def __init__(self, duration_seconds: float):
        self.duration_seconds = duration_seconds
        self.since: float | None = None

    def reset(self):
        self.since = None

    def update(self, now: float, eligible: bool) -> bool:
        if not eligible:
            self.reset()
            return False
        if self.since is None:
            self.since = now
        return now - self.since >= self.duration_seconds

