import asyncio
import logging
import math
import threading
import time

logger = logging.getLogger('uvicorn.error')


class StockRequestCancelled(Exception):
    pass


class StockRateLimiter:
    """Shared pacing for WB stock reads and writes."""

    def __init__(self, interval: float = 0.2, fallback: float = 30):
        if not math.isfinite(interval) or interval <= 0 or not math.isfinite(fallback) or fallback <= 0:
            raise ValueError('Интервал должен быть положительным')
        self.interval = interval
        self.fallback = fallback
        self._next = 0.0
        self._lock = threading.Lock()
        self._dispatch = threading.Lock()

    def delay(self) -> float:
        with self._lock:
            return self._next - time.monotonic()

    async def acquire(self) -> None:
        while True:
            with self._lock:
                now = time.monotonic()
                delay = self._next - now
                if delay <= 0:
                    self._next = now + self.interval
                    return
            logger.info('Ожидание лимита WB: %.3f с', delay)
            await asyncio.sleep(delay)

    def begin_dispatch(self, allowed) -> None:
        while not self._dispatch.acquire(timeout=0.1):
            if not allowed():
                raise StockRequestCancelled()
        try:
            while allowed():
                delay = self.delay()
                if delay <= 0:
                    return
                time.sleep(min(delay, 0.1))
            raise StockRequestCancelled()
        except BaseException:
            self._dispatch.release()
            raise

    def finish_dispatch(self) -> None:
        with self._lock:
            self._next = max(self._next, time.monotonic() + self.interval)
        self._dispatch.release()

    async def penalize(self, status: int, headers) -> None:
        self.record_response(status, headers)

    def record_response(self, status: int, headers) -> None:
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
            with self._lock:
                self._next = max(self._next, time.monotonic() + delay)
