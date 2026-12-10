import asyncio
import hashlib
import os
import sqlite3
import time

import pytest

from app.config import MYTISHCHI_WAREHOUSE_ID, Settings, WAREHOUSE_ID
from app.intake import read_stocks
from app.runtime import Runtime, now, read_status
from app.storage import initialize_database


@pytest.mark.parametrize(
    ('rows', 'reason'),
    [('123;Основной;1\n123;Незнакомый;2\n', 'invalid_warehouse'),
     ('123;Основной;1\n', 'missing_warehouse')],
)
def test_round2_requires_two_recognized_warehouses(tmp_path, rows, reason):
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;склад;остаток\n' + rows, encoding='utf-8-sig')
    intake = read_stocks(source, now, round2_sha256=hashlib.sha256(source.read_bytes()).hexdigest())
    assert intake.check.reason == reason
    assert intake.by_warehouse == {}


def test_round2_rejects_changed_valid_csv_before_delivery(tmp_path, monkeypatch):
    from app import fbs

    class Marketplace:
        def catalog(self):
            pytest.fail('A changed snapshot must not reach delivery')

        def put_stocks(self, *args, **kwargs):
            pytest.fail('A changed snapshot must not be sent')

        def close(self):
            pass

    class Orders:
        status = {}

        def __init__(self, *args, **kwargs):
            pass

    monkeypatch.setattr(fbs, 'MarkedOrders', Orders)
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;склад;остаток\n123;Основной;8\n123;Мытищи;5\n', encoding='utf-8-sig')
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    source.write_text('баркод;склад;остаток\n123;Основной;9\n123;Мытищи;5\n', encoding='utf-8-sig')
    settings = Settings('https://example.test', 'https://example.test', 'https://example.test',
                        'synthetic', tmp_path, tmp_path / 'db.sqlite', .02, .1,
                        round2_enabled=True, round2_stocks_sha256=digest,
                        round2_marking_codes='010123456789012321serial')
    initialize_database(settings.database_path)
    runtime = Runtime(settings, client=Marketplace())
    asyncio.run(runtime.tick())
    assert runtime.input_reason
    assert not runtime.allowed()
    assert runtime.catalog_task is None


def test_round2_delivers_same_barcode_independently(tmp_path, monkeypatch):
    from app import fbs

    sent = []

    class Marketplace:
        def catalog(self):
            return {'123': {77}}

        def put_stocks(self, amounts, context, *, warehouse_id=WAREHOUSE_ID):
            sent.append((warehouse_id, amounts))

        def get_stocks(self, sizes, context, *, warehouse_id=WAREHOUSE_ID):
            return {}

        def close(self):
            pass

    class Orders:
        status = {}

        def __init__(self, path, client, *, codes_content, ready):
            assert codes_content == '010123456789012321serial'
            self.ready = ready

        def initialize(self):
            assert not self.ready()

        def poll(self):
            assert not sent
            sent.append(('orders_polled', {}))

        async def run(self):
            while not self.ready():
                await asyncio.sleep(.01)
            assert (MYTISHCHI_WAREHOUSE_ID, {77: 5}) in sent
            self.status = {'available_codes': 4}
            await asyncio.Future()

    monkeypatch.setattr(fbs, 'MarkedOrders', Orders)
    source = tmp_path / 'stocks.csv'
    source.write_text('баркод;склад;остаток\n123;Основной;8\n123;Мытищи;5\n', encoding='utf-8-sig')
    old = time.time() - 7200
    os.utime(source, (old, old))
    settings = Settings('https://example.test', 'https://example.test', 'https://example.test',
                        'synthetic', tmp_path, tmp_path / 'db.sqlite', .02, .1, round2_enabled=True,
                        round2_stocks_sha256=hashlib.sha256(source.read_bytes()).hexdigest(),
                        round2_marking_codes='010123456789012321serial')
    initialize_database(settings.database_path)
    with sqlite3.connect(settings.database_path) as connection:
        connection.execute("INSERT INTO synced_barcodes VALUES ('previous', '24')")
    runtime = Runtime(settings, client=Marketplace(), interval=.05, retry_delay=.01)

    async def verify():
        task = asyncio.create_task(runtime.run())
        try:
            while True:
                if task.done():
                    await task
                status = read_status(settings.database_path)
                if (status.get('fbs', {}).get('available_codes') == 4 and
                        all(state['updated'] == 1 for state in status.get('warehouses', {}).values())):
                    return
                await asyncio.sleep(.01)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    asyncio.run(asyncio.wait_for(verify(), timeout=5))
    assert sent[0] == ('orders_polled', {})
    assert sorted(sent[1:]) == [(WAREHOUSE_ID, {77: 8}), (MYTISHCHI_WAREHOUSE_ID, {77: 5})]
    with sqlite3.connect(settings.database_path) as connection:
        assert connection.execute('SELECT attempt_id, amount FROM stock_attempts').fetchall() == [
            (runtime.delivery.generation, '8'),
        ]
        assert connection.execute('SELECT attempt_id, amount FROM mytishchi_stock_attempts').fetchall() == [
            (runtime.mytishchi.generation, '5'),
        ]
        assert connection.execute('SELECT barcode FROM synced_barcodes ORDER BY barcode').fetchall() == [
            ('123',), ('previous',),
        ]
        assert connection.execute('SELECT barcode FROM mytishchi_synced_barcodes').fetchall() == [('123',)]
