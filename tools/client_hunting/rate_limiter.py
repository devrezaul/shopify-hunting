"""Token-bucket rate limiter for async operations."""
from __future__ import annotations

import asyncio
import time
import logging

logger = logging.getLogger(__name__)


class TokenBucketRateLimiter:
    """Async rate limiter using the token-bucket algorithm.

    Parameters
    ----------
    rate:
        Tokens added per second (i.e., maximum sustained request rate).
    burst:
        Maximum number of tokens the bucket can hold (i.e., burst size).
    """

    def __init__(self, rate: float, burst: int = 1) -> None:
        if rate <= 0:
            raise ValueError("Rate must be positive")
        if burst < 1:
            raise ValueError("Burst must be at least 1")

        self.rate: float = rate
        self.burst: int = burst
        self._tokens: float = float(burst)
        self._last_refill: float = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self, timeout: float | None = 60.0) -> None:
        """Block until a token is available, then consume it.

        Parameters
        ----------
        timeout:
            Maximum seconds to wait for a token. ``None`` means wait forever.
            Raises ``TimeoutError`` if the token is not acquired in time.

        Uses a retry loop so the lock is never held during ``asyncio.sleep()``,
        allowing other coroutines to proceed while one waits for a token.
        """
        deadline = time.monotonic() + timeout if timeout is not None else None
        while True:
            if deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Rate limiter acquire timed out after {timeout}s"
                )
            async with self._lock:
                now = time.monotonic()
                elapsed = now - self._last_refill
                self._tokens = min(
                    float(self.burst), self._tokens + elapsed * self.rate,
                )
                self._last_refill = now

                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return

                wait = (1.0 - self._tokens) / self.rate
                logger.debug(
                    "Rate limiter waiting %.2fs (tokens=%.2f)", wait, self._tokens,
                )
            if deadline is not None:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError(
                        f"Rate limiter acquire timed out after {timeout}s"
                    )
                await asyncio.sleep(min(wait, remaining))
            else:
                await asyncio.sleep(wait)
