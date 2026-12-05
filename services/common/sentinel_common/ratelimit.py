"""Thread-safe token bucket rate limiter shared across Sentinel Cloud services."""

from __future__ import annotations

import threading
import time
from typing import Callable, Optional


class TokenBucket:
    """Thread-safe token bucket rate limiter with injectable monotonic clock."""

    def __init__(
        self,
        rate_per_s: float,
        capacity: Optional[float] = None,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self.rate_per_s = max(0.1, float(rate_per_s))
        self.capacity = max(1.0, float(capacity if capacity is not None else self.rate_per_s))
        self._clock = clock
        self._tokens = self.capacity
        self._last_ts = self._clock()
        self._lock = threading.Lock()

    def allow(self, cost: float = 1.0) -> bool:
        """Consume ``cost`` tokens if available; return True if allowed."""
        with self._lock:
            now = self._clock()
            elapsed = max(0.0, now - self._last_ts)
            self._last_ts = now
            self._tokens = min(self.capacity, self._tokens + elapsed * self.rate_per_s)
            if self._tokens >= cost:
                self._tokens -= cost
                return True
            return False
