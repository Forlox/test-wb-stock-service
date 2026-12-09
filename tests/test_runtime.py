import asyncio
from pathlib import Path

import httpx

from app.config import Settings
from app.runtime import Runtime, read_status


class FakeWB:
    def __init__(self):
        self.calls = []
        self.failures = 1

    def catalog(self):
        return {'123': {1}}

    def put_stocks(self, stocks, context):
        self.calls.append(stocks.copy())
        if self.failures:
            self.failures -= 1
            request = httpx.Request('PUT', 'https://example.test')
            raise httpx.HTTPStatusError('failed', request=request, response=httpx.Response(500, request=request))

    def get_stocks(self, sizes, context):
        return {size: 5 for size in sizes}

    def close(self):
        pass


def settings(path):
    return Settings('https://example.test', 'https://example.test', 'https://example.test',
                    'synthetic', path, path / 'db.sqlite')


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
