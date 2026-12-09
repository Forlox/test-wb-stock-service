import asyncio
import sqlite3
import threading
import time
from datetime import datetime, timezone

import httpx
import pytest

from app.calculation import Calculation
from app.config import Settings
from app.delivery import Delivery
from app.intake import FileCheck, Intake
from app.rate_limit import StockRateLimiter
from app.storage import initialize_database
from app.wb_client import WBClient


def calculation(amounts):
    return Calculation(amounts, {size: {str(size): amount} for size, amount in amounts.items()}, ())


class FakeWB:
    def __init__(self):
        self.calls = []
        self.stocks = {}
        self.fail = False
        self.failed = threading.Event()

    def put_stocks(self, amounts, context):
        self.calls.append((context.run, dict(amounts)))
        if self.fail:
            self.fail = False
            self.failed.set()
            raise httpx.ReadTimeout('timeout')
        self.stocks.update(amounts)

    def get_stocks(self, sizes, context):
        self.calls.append(('read', tuple(sizes)))
        return {size: self.stocks[size] for size in sizes if size in self.stocks}


async def wait_for(predicate):
    async with asyncio.timeout(3):
        while not predicate():
            await asyncio.sleep(.005)


def test_retry_whole_file_and_count_unique(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        delivery = Delivery(path, client, lambda: True, workers=1, batch_size=1,
                            limiter=StockRateLimiter(.001), retry_delay=.01)
        await delivery.submit('one', calculation({1: 0, 2: 8}))
        original = client.put_stocks

        def fail_second(amounts, context):
            if amounts == {2: 8} and not client.failed.is_set():
                client.fail = True
            original(amounts, context)

        client.put_stocks = fail_second
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(lambda: delivery.status().updated == {1, 2})
            writes = [amount for kind, amount in client.calls if kind == 'one']
            assert writes == [{1: 0}, {2: 8}, {1: 0}, {2: 8}]
            assert any(kind == 'read' for kind, _ in client.calls)
            assert delivery.status().pending == set()
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_timeout_reconciliation_with_duplicate_stock_rows(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        settings = Settings('https://content.example', 'https://market.example',
                            'https://common.example', 'test-token', tmp_path, path)
        first_write = True
        read_amount = 7

        def respond(request):
            nonlocal first_write
            if request.method == 'PUT':
                if first_write:
                    first_write = False
                    raise httpx.ReadTimeout('timeout', request=request)
                return httpx.Response(204)
            return httpx.Response(200, json={'stocks': [
                {'chrtId': 1, 'amount': 0}, {'chrtId': 1, 'amount': read_amount},
            ]})

        with WBClient(settings, httpx.MockTransport(respond), stock_limiter=StockRateLimiter(.001)) as client:
            delivery = Delivery(path, client, lambda: True, retry_delay=.01)
            await delivery.submit('one', calculation({1: 0}))
            task = asyncio.create_task(delivery.run())
            try:
                await wait_for(lambda: delivery.completed_generation == 'one')
                assert await delivery.reconcile() == (False, False)
                assert delivery.last_checked_at is None
                read_amount = 0
                assert await delivery.reconcile() == (True, False)
                assert delivery.last_checked_at is not None
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_new_generation_cancels_old_retry_and_blocks_stale(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        client.fail = True
        permitted = [True]
        delivery = Delivery(path, client, lambda: permitted[0], workers=1,
                            limiter=StockRateLimiter(.001), retry_delay=.2)
        await delivery.submit('old', calculation({1: 8}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(client.failed.is_set)
            permitted[0] = False
            await delivery.submit('new', calculation({1: 0}))
            await asyncio.sleep(.03)
            assert [v for k, v in client.calls if k == 'new'] == []
            permitted[0] = True
            await wait_for(lambda: delivery.status().updated == {1})
            assert [v for k, v in client.calls if k == 'old'] == [{1: 8}]
            assert client.stocks[1] == 0
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_interrupted_batch_is_read_after_restart(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        with sqlite3.connect(path) as connection:
            connection.execute('INSERT INTO delivery_batches (batch_id, generation, amounts, state) VALUES (?, ?, ?, ?)', ('b', 'old', '{"1": 8}', 'sending'))
        client = FakeWB()
        client.stocks[1] = 8
        delivery = Delivery(path, client, lambda: True, limiter=StockRateLimiter(.001))
        assert await delivery.reconcile() == (True, False)
        assert client.calls == [('read', (1,))]
        with sqlite3.connect(path) as connection:
            assert connection.execute('SELECT state FROM delivery_batches').fetchone() == ('sending',)

    asyncio.run(run())


def test_late_application_is_detected_and_repaired(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        client.fail = True
        delivery = Delivery(path, client, lambda: True, limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit('one', calculation({1: 0}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(lambda: delivery.status().updated == {1})
            client.stocks[1] = 8
            await wait_for(lambda: client.stocks[1] == 0)
            assert len([1 for kind, _ in client.calls if kind == 'one']) >= 3
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_429_wait(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        starts = []
        active = [0, 0]
        lock = threading.Lock()
        original = client.put_stocks

        def slow(amounts, context):
            with lock:
                starts.append(time.monotonic())
                active[0] += 1
                active[1] = max(active)
                first = len(starts) == 1
            try:
                if first:
                    request = httpx.Request('PUT', 'https://example.test')
                    response = httpx.Response(429, headers={'X-Ratelimit-Retry': '0.05'}, request=request)
                    raise httpx.HTTPStatusError('429', request=request, response=response)
                time.sleep(.03)
                original(amounts, context)
            finally:
                with lock:
                    active[0] -= 1

        client.put_stocks = slow
        delivery = Delivery(path, client, lambda: True, workers=1, batch_size=1,
                            limiter=StockRateLimiter(.005), retry_delay=.01)
        await delivery.submit('one', calculation({1: 1, 2: 2, 3: 3}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(lambda: delivery.status().updated == {1, 2, 3})
            assert starts[1] - starts[0] >= .045
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_requests_can_overlap(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        barrier = threading.Barrier(2, timeout=2)
        original = client.put_stocks

        def overlapping(amounts, context):
            barrier.wait()
            original(amounts, context)

        client.put_stocks = overlapping
        delivery = Delivery(path, client, lambda: True, workers=2, batch_size=1,
                            limiter=StockRateLimiter(.001), retry_delay=.01)
        await delivery.submit('one', calculation({1: 1, 2: 2}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(lambda: delivery.status().updated == {1, 2})
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_slow_old_request_does_not_block_independent_new_zero(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        entered, release = threading.Event(), threading.Event()
        original = client.put_stocks

        def delayed(amounts, context):
            if context.run == 'old':
                entered.set()
                release.wait(timeout=3)
            original(amounts, context)

        client.put_stocks = delayed
        delivery = Delivery(path, client, lambda: True, workers=2, batch_size=1,
                            limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit('old', calculation({1: 8}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(entered.is_set)
            await delivery.submit('new', calculation({2: 0}))
            await wait_for(lambda: client.stocks.get(2) == 0)
            assert not release.is_set()
        finally:
            release.set()
            await wait_for(lambda: not delivery._active)
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_failed_reconciliation_does_not_block_new_delivery(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        with sqlite3.connect(path) as connection:
            connection.execute('INSERT INTO delivery_batches (batch_id, generation, amounts, state) VALUES (?, ?, ?, ?)', ('b', 'old', '{"1": 8}', 'sending'))
        client = FakeWB()

        def read_fails(sizes, context):
            raise httpx.ReadTimeout('read unavailable')

        client.get_stocks = read_fails
        delivery = Delivery(path, client, lambda: True, limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit('new', calculation({2: 0}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(lambda: client.stocks.get(2) == 0)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_timeout_then_missing_barcode_recalculates_zero(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        failed, allow_read = threading.Event(), threading.Event()
        original_put, original_get = client.put_stocks, client.get_stocks

        def put(amounts, context):
            if context.run == 'old':
                client.stocks.update(amounts)
                failed.set()
                raise httpx.ReadTimeout('response lost')
            original_put(amounts, context)

        def read(sizes, context):
            allow_read.wait(timeout=3)
            return original_get(sizes, context)

        client.put_stocks, client.get_stocks = put, read
        now = datetime.now(timezone.utc)
        def intake(stocks):
            return Intake(FileCheck(None, now, now, None), stocks, ())
        delivery = Delivery(path, client, lambda: True, limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit_intake('old', intake({'a': 8}), {'a': {1}, 'b': {2}})
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(failed.is_set)
            await delivery.submit_intake('new', intake({'b': 1}), {'a': {1}, 'b': {2}})
            allow_read.set()
            await wait_for(lambda: client.stocks.get(1) == 0)
            assert delivery.history.known()['a'] == 1
            latest = intake({'b': 1})
            await delivery.submit_intake('new', latest, {'a': {1}, 'b': {2}})
            restarted = Delivery(path, client, lambda: True, limiter=StockRateLimiter(.001))
            await restarted.submit_intake('new', latest, {'a': {1}, 'b': {2}})
            assert restarted.plan.amounts == {1: 0, 2: 1}
        finally:
            allow_read.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_locked_old_size_does_not_block_independent_size_in_new_batch(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        entered, release = threading.Event(), threading.Event()
        original = client.put_stocks

        def delayed(amounts, context):
            if context.run == 'old':
                entered.set()
                release.wait(timeout=3)
            original(amounts, context)

        client.put_stocks = delayed
        delivery = Delivery(path, client, lambda: True, workers=2, batch_size=1000,
                            limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit('old', calculation({1: 8}))
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(entered.is_set)
            await delivery.submit('new', calculation({1: 0, 2: 0}))
            await wait_for(lambda: client.stocks.get(2) == 0)
            assert not release.is_set()
        finally:
            release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())


def test_rejected_intake_does_not_replace_source(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        delivery = Delivery(path, FakeWB(), lambda: True)
        now = datetime.now(timezone.utc)
        valid = Intake(FileCheck(None, now, now, None), {'a': 1}, ())
        invalid = Intake(FileCheck('invalid_header', now, now, None), {}, ())
        await delivery.submit_intake('one', valid, {'a': {1}})
        source = delivery._source
        with pytest.raises(ValueError):
            await delivery.submit_intake('bad', invalid, {'a': {1}})
        assert delivery._source is source
        changed = Intake(FileCheck(None, now, now, None), {'a': 2}, ())
        with pytest.raises(ValueError):
            await delivery.submit_intake('one', changed, {'a': {1}})
        assert delivery._source is source

    asyncio.run(run())


def test_stop_waits_for_inflight_and_cancels_unsent(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        entered, release = threading.Event(), threading.Event()
        original = client.put_stocks

        def delayed(amounts, context):
            entered.set()
            release.wait(timeout=3)
            original(amounts, context)

        client.put_stocks = delayed
        delivery = Delivery(path, client, lambda: True, workers=1, batch_size=1,
                            limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit('one', calculation({1: 1, 2: 2}))
        task = asyncio.create_task(delivery.run())
        await wait_for(entered.is_set)
        task.cancel()
        await asyncio.sleep(.03)
        assert not task.done()
        release.set()
        await asyncio.gather(task, return_exceptions=True)
        assert len(client.calls) == 1
        assert not delivery._active

    asyncio.run(run())


def test_stop_interrupts_reconciliation_waiting_for_limit(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        with sqlite3.connect(path) as connection:
            connection.execute('INSERT INTO delivery_batches (batch_id, generation, amounts, state) VALUES (?, ?, ?, ?)', ('b', 'old', '{"1": 8}', 'sending'))
        client = FakeWB()
        limiter = StockRateLimiter(.001)
        await limiter.penalize(429, {'X-Ratelimit-Retry': '3600'})
        delivery = Delivery(path, client, lambda: True, limiter=limiter, retry_delay=.02)
        task = asyncio.create_task(delivery.run())
        await asyncio.sleep(.03)
        task.cancel()
        await asyncio.wait_for(asyncio.gather(task, return_exceptions=True), timeout=1)
        assert client.calls == []

    asyncio.run(run())


def test_late_old_success_does_not_replace_new_mapping(tmp_path):
    async def run():
        path = tmp_path / 'state.db'
        initialize_database(path)
        client = FakeWB()
        entered, release = threading.Event(), threading.Event()
        original = client.put_stocks

        def delayed(amounts, context):
            if context.run == 'old':
                entered.set()
                release.wait(timeout=3)
            original(amounts, context)

        client.put_stocks = delayed
        now = datetime.now(timezone.utc)
        def intake(stocks):
            return Intake(FileCheck(None, now, now, None), stocks, ())
        delivery = Delivery(path, client, lambda: True, workers=2,
                            limiter=StockRateLimiter(.001), retry_delay=.02)
        await delivery.submit_intake('old', intake({'a': 8}), {'a': {1}})
        task = asyncio.create_task(delivery.run())
        try:
            await wait_for(entered.is_set)
            await delivery.submit_intake('new', intake({'a': 5}), {'a': {2}})
            await wait_for(lambda: delivery.history.known().get('a') == 2)
            release.set()
            await wait_for(lambda: client.stocks.get(1) == 8)
            await wait_for(lambda: not delivery._active)
            assert delivery.history.known()['a'] == 2
        finally:
            release.set()
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
