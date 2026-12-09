import asyncio
import logging
import math
import time

logger = logging.getLogger('uvicorn.error')


class StockRateLimiter:
    """Shared pacing for WB stock reads and writes."""

    def __init__(self, interval: float = 0.2, fallback: float = 30):
        if not math.isfinite(interval) or interval <= 0 or not math.isfinite(fallback) or fallback <= 0:
            raise ValueError('Интервал должен быть положительным')
        self.interval = interval
        self.fallback = fallback
        self._next = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        while True:
            async with self._lock:
                now = time.monotonic()
                delay = self._next - now
                if delay <= 0:
                    self._next = now + self.interval
                    return
            logger.info('Ожидание лимита WB: %.3f с', delay)
            await asyncio.sleep(delay)

    async def penalize(self, status: int, headers) -> None:
        delay = self.interval * 9 if 400 <= status < 500 else 0
        if status == 429:
            waits = []
            for name in ('X-Ratelimit-Retry', 'Retry-After'):
                try:
                    value = float(headers.get(name, ''))
                    if 0 <= value < float('inf'):
                        waits.append(value)
                except (TypeError, ValueError):
                    pass
            delay = max(delay, max(waits, default=self.fallback))
        if delay:
            async with self._lock:
                self._next = max(self._next, time.monotonic() + delay)
