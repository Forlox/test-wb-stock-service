import asyncio
import time

from app.rate_limit import StockRateLimiter


def test_shared_limiter_spaces_concurrent_requests():
    async def run():
        limiter = StockRateLimiter(0.02)
        started = []

        async def request():
            await limiter.acquire()
            started.append(time.monotonic())

        await asyncio.gather(*(request() for _ in range(3)))
        assert all(b - a >= 0.018 for a, b in zip(started, started[1:]))

    asyncio.run(run())


def test_rate_limit_penalty_delays_waiters():
    async def run():
        limiter = StockRateLimiter(0.001)
        await limiter.penalize(429, {'X-Ratelimit-Retry': '0.04'})
        start = time.monotonic()
        await limiter.acquire()
        assert time.monotonic() - start >= 0.035

    asyncio.run(run())
