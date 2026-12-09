import asyncio
import threading
import sqlite3
from pathlib import Path

import httpx
import pytest

from app.config import Settings
from app.runtime import Runtime, read_status
from app.storage import initialize_database
from app.intake import read_stocks
from app.runtime import now


class FakeWB:
    def __init__(self):
        self.calls = []
        self.failures = 1
        self.stocks = {1: 5}

    def catalog(self):
        return {'123': {1}}

    def put_stocks(self, stocks, context):
        self.calls.append(stocks.copy())
        if self.failures:
            self.failures -= 1
            request = httpx.Request('PUT', 'https://example.test')
            raise httpx.HTTPStatusError('failed', request=request, response=httpx.Response(500, request=request))
        self.stocks.update(stocks)

    def get_stocks(self, sizes, context):
        return {size: self.stocks[size] for size in sizes if size in self.stocks}

    def close(self):
        pass


def settings(path):
    return Settings('https://example.test', 'https://example.test', 'https://example.test',
                    'synthetic', path, path / 'db.sqlite', 0.02, 0.1)


def test_once_retries_and_persists_status(tmp_path):
    (tmp_path / 'stocks.csv').write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    client = FakeWB()
    runtime = Runtime(settings(tmp_path), client=client, interval=0.1, retry_delay=0.01)

    async def run():
        await asyncio.wait_for(runtime.run(once=True), timeout=5)

    asyncio.run(run())
    assert client.calls == [{1: 5}, {1: 5}]
    state = read_status(tmp_path / 'db.sqlite')
    assert state['updated'] == 1
    assert state['last_response']


def test_missing_then_recovery(tmp_path):
    client = FakeWB()
    client.failures = 0
    runtime = Runtime(settings(tmp_path), client=client, interval=0.05, retry_delay=0.01)

    async def run():
        task = asyncio.create_task(runtime.run(once=True))
        await asyncio.sleep(0.1)
        assert not client.calls
        assert read_status(tmp_path / 'db.sqlite')['waiting'] == 'missing'
        (tmp_path / 'stocks.csv').write_text('баркод;остаток\n123;5\n', encoding='utf-8')
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(run())
    assert client.calls == [{1: 5}]


def test_new_file_supersedes_failed_attempt(tmp_path):
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    client = FakeWB()
    runtime = Runtime(settings(tmp_path), client=client, interval=0.03, retry_delay=0.4)

    async def run():
        task = asyncio.create_task(runtime.run(once=True))
        while not client.calls:
            await asyncio.sleep(0.01)
        source.write_text('баркод;остаток\n123;0\n', encoding='utf-8')
        await asyncio.wait_for(task, timeout=5)

    asyncio.run(run())
    assert client.calls == [{1: 5}, {1: 0}]


def test_missing_during_retry_is_reported_without_next_tick(tmp_path):
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    client = FakeWB()
    runtime = Runtime(settings(tmp_path), client=client, interval=10, retry_delay=0.05)

    async def run():
        task = asyncio.create_task(runtime.run())
        while not client.calls:
            await asyncio.sleep(0.01)
        source.unlink()
        for _ in range(100):
            if read_status(tmp_path / 'db.sqlite').get('waiting') == 'missing':
                break
            await asyncio.sleep(0.01)
        else:
            raise AssertionError('missing file was not reported during retry')
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
    assert client.calls == [{1: 5}]


def test_new_catalog_wait_does_not_show_old_counts(tmp_path):
    initialize_database(tmp_path / 'db.sqlite')
    runtime = Runtime(settings(tmp_path), client=FakeWB())
    runtime.current_id = 'new'
    runtime.accepted_id = 'old'
    runtime.input_reason = None
    runtime.delivery.updated.add(1)
    runtime.save_status()
    state = read_status(tmp_path / 'db.sqlite')
    assert state['updated'] == 0
    assert state['waiting'] == 'ожидание каталога WB'


def test_file_removed_after_batch_record_cancels_before_http(tmp_path):
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    client = FakeWB()
    runtime = Runtime(settings(tmp_path), client=client, interval=10, retry_delay=0.01)
    record = runtime.delivery._record

    def remove_after_record(*args):
        record(*args)
        source.unlink()

    runtime.delivery._record = remove_after_record

    async def run():
        task = asyncio.create_task(runtime.run())
        for _ in range(100):
            if runtime.input_reason == 'missing':
                break
            await asyncio.sleep(0.01)
        else:
            raise AssertionError('missing file was not detected')
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)

    asyncio.run(run())
    assert client.calls == []


def test_slow_freshness_check_cannot_authorize_new_generation(tmp_path, monkeypatch):
    import app.runtime as runtime_module

    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    runtime = Runtime(settings(tmp_path), client=FakeWB())
    runtime.intake = read_stocks(source, now)
    runtime.current_id = runtime.accepted_id = 'old'
    runtime.input_reason = None
    original = runtime_module.check_file
    entered, resume = threading.Event(), threading.Event()

    def delayed(*args):
        entered.set()
        assert resume.wait(2)
        return original(*args)

    monkeypatch.setattr(runtime_module, 'check_file', delayed)
    result = []
    thread = threading.Thread(target=lambda: result.append(runtime.allowed()))
    thread.start()
    assert entered.wait(2)
    source.write_text('баркод;остаток\n123;0\n', encoding='utf-8')
    runtime.intake = read_stocks(source, now)
    runtime.current_id = runtime.accepted_id = 'new'
    resume.set()
    thread.join(2)
    assert result == [False]
    assert runtime.input_reason is None


def test_unexpected_catalog_processing_error_stops_runtime(tmp_path):
    (tmp_path / 'stocks.csv').write_text('баркод;остаток\n123;5\n', encoding='utf-8')
    runtime = Runtime(settings(tmp_path), client=FakeWB(), interval=0.05)

    async def broken_submit(*args):
        raise RuntimeError('synthetic failure')

    runtime.delivery.submit_intake = broken_submit

    async def run():
        with pytest.raises(RuntimeError, match='каталога'):
            await asyncio.wait_for(runtime.run(), timeout=3)

    asyncio.run(run())


def test_reconciliation_monitor_failure_stops_runtime(tmp_path):
    runtime = Runtime(settings(tmp_path), client=FakeWB(), interval=0.05)

    def broken_queue():
        raise sqlite3.OperationalError('synthetic failure')

    runtime.delivery._uncertain = broken_queue

    async def run():
        with pytest.raises(sqlite3.OperationalError, match='synthetic failure'):
            await asyncio.wait_for(runtime.run(), timeout=3)

    asyncio.run(run())
