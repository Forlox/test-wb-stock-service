import asyncio
import hashlib
import json
import logging
import sqlite3
import threading
from dataclasses import asdict
from datetime import datetime, timezone

import httpx

from app.config import ConfigurationError, MYTISHCHI_WAREHOUSE_ID
from app.delivery import Delivery
from app.intake import check_file, read_approved_snapshot, read_stocks
from app.rate_limit import StockRateLimiter
from app.process_lock import ProcessLock
from app.storage import initialize_database, initialize_mytishchi_storage
from app.wb_client import WBClient

logger = logging.getLogger('uvicorn.error')


def now():
    return datetime.now(timezone.utc)


def iso(value):
    return value.isoformat() if value else None


class Runtime:
    def __init__(self, settings, *, client=None, interval=60, retry_delay=1):
        if settings.round2_enabled and not settings.round2_stocks_sha256:
            raise ConfigurationError('Для второго раунда требуется SHA-256 исходной выгрузки')
        if settings.round2_enabled and not settings.round2_marking_codes:
            raise ConfigurationError('Для второго раунда требуются коды маркировки')
        self.settings = settings
        self.path = settings.stocks_dir / 'stocks.csv'
        limiter = StockRateLimiter(settings.stock_request_interval, settings.stock_429_fallback)
        self.client = client or WBClient(settings, stock_limiter=limiter)
        self.lock = ProcessLock(settings.database_path)
        self.interval = interval
        self.retry_delay = retry_delay
        self.intake = None
        self.current_id = None
        self.accepted_id = None
        self.input_reason = 'ожидание выгрузки'
        self.catalog_task = None
        self.last_pass = None
        self.previous = {}
        self.state_lock = threading.Lock()
        self.delivery = Delivery(settings.database_path, self.client, self.allowed, retry_delay=retry_delay,
                                 limiter=limiter)
        self.mytishchi = None
        self.orders = None
        self.mytishchi_previously_sent = False
        if settings.round2_enabled:
            from app.fbs import MarkedOrders

            self.mytishchi = Delivery(settings.database_path, self.client, self.allowed, retry_delay=retry_delay,
                                     limiter=limiter, warehouse_id=MYTISHCHI_WAREHOUSE_ID)
            self.orders = MarkedOrders(settings.database_path, self.client,
                                       codes_content=settings.round2_marking_codes, ready=self.mytishchi_sent)

    def mytishchi_sent(self):
        return self.mytishchi_previously_sent or self.mytishchi.last_response_at is not None

    def allowed(self):
        with self.state_lock:
            intake = self.intake
            generation = self.current_id
            if self.input_reason or intake is None or self.accepted_id != generation:
                return False
        if self.mytishchi:
            check, _ = read_approved_snapshot(self.path, now, self.settings.round2_stocks_sha256)
        else:
            check = check_file(self.path, now)
        with self.state_lock:
            current = generation == self.current_id and intake is self.intake and self.accepted_id == generation
            if check.reason and current:
                self.input_reason = check.reason
            same_snapshot = self.mytishchi is not None or check.modified_at == intake.check.modified_at
            return current and not self.input_reason and check.reason is None and same_snapshot

    async def tick(self):
        digest = self.settings.round2_stocks_sha256 if self.mytishchi else None
        result = await asyncio.to_thread(read_stocks, self.path, now, round2_sha256=digest)
        self.last_pass = now()
        if result.check.reason:
            with self.state_lock:
                self.input_reason = result.check.reason
            self.save_status()
            return
        payload = {'modified': iso(result.check.modified_at), 'stocks': result.stocks,
                   'errors': [asdict(error) for error in result.errors]}
        if self.mytishchi:
            payload = {'snapshot_sha256': digest, 'warehouses': {
                name: {'stocks': part.stocks, 'errors': [asdict(error) for error in part.errors]}
                for name, part in result.by_warehouse.items()
            }}
        generation = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        if generation != self.current_id or self.input_reason:
            with self.state_lock:
                self.current_id = generation
                self.intake = result
                self.input_reason = None
            if self.catalog_task:
                self.catalog_task.cancel()
            self.catalog_task = asyncio.create_task(self.submit(result, generation))
        self.save_status()

    async def submit(self, intake, generation):
        while generation == self.current_id and not self.input_reason:
            try:
                catalog = await asyncio.to_thread(self.client.catalog)
            except (httpx.HTTPError, ValueError) as error:
                logger.warning('Каталог WB недоступен: %s', type(error).__name__)
                await asyncio.sleep(self.retry_delay)
                continue
            if generation != self.current_id or self.input_reason:
                return
            if self.mytishchi:
                await self.delivery.submit_intake(generation, intake.by_warehouse['Основной'], catalog)
                await self.mytishchi.submit_intake(generation, intake.by_warehouse['Мытищи'], catalog)
            else:
                await self.delivery.submit_intake(generation, intake, catalog)
            with self.state_lock:
                self.accepted_id = generation
            return

    def save_status(self):
        state = self.delivery.status()
        prior = self.previous if state.generation is None else {}
        submitting = self.current_id is not None and self.accepted_id != self.current_id
        with sqlite3.connect(self.settings.database_path) as connection:
            checked = connection.execute('SELECT max(checked_at) FROM delivery_batches').fetchone()[0]
            value = {'file_time': iso(self.intake.check.modified_at) if self.intake else self.previous.get('file_time'),
                     'detected_at': iso(self.intake.check.detected_at) if self.intake else self.previous.get('detected_at'),
                     'last_pass': iso(self.last_pass) or self.previous.get('last_pass'),
                     'last_response': iso(self.delivery.last_response_at) or self.previous.get('last_response'),
                     'last_checked': iso(self.delivery.last_checked_at) or checked,
                     'updated': 0 if submitting else (len(state.updated) if not prior else prior.get('updated', 0)),
                     'pending': 0 if submitting else (len(state.pending) if not prior else prior.get('pending', 0)),
                     'skipped': 0 if submitting else (state.skipped if not prior else prior.get('skipped', 0)),
                     'waiting': self.input_reason or ('ожидание каталога WB' if self.accepted_id != self.current_id else state.waiting),
                     'diagnostics': [] if submitting else ([asdict(item) for item in state.diagnostics] if not prior else prior.get('diagnostics', [])),
                     'delivery_error': None if submitting else self.delivery.last_error}
            if self.mytishchi:
                secondary = self.mytishchi.status()
                secondary_prior = self.previous.get('warehouses', {}).get('Мытищи', {}) if secondary.generation is None else {}
                value['warehouses'] = {
                    'Основной': {key: value[key] for key in ('updated', 'pending', 'skipped', 'waiting',
                                                             'last_response', 'delivery_error', 'diagnostics')},
                    'Мытищи': {'updated': 0 if submitting else secondary_prior.get('updated', len(secondary.updated)),
                                'pending': 0 if submitting else secondary_prior.get('pending', len(secondary.pending)),
                                'skipped': 0 if submitting else secondary_prior.get('skipped', secondary.skipped),
                                'waiting': value['waiting'] if submitting or self.input_reason else secondary.waiting,
                                'last_response': iso(self.mytishchi.last_response_at) or secondary_prior.get('last_response'),
                                'delivery_error': None if submitting else self.mytishchi.last_error,
                                'diagnostics': [] if submitting else secondary_prior.get('diagnostics', [asdict(item) for item in secondary.diagnostics])},
                }
                value['fbs'] = self.orders.status
            connection.execute('CREATE TABLE IF NOT EXISTS runtime_status (id INTEGER PRIMARY KEY, payload TEXT NOT NULL)')
            connection.execute('INSERT OR REPLACE INTO runtime_status VALUES (1, ?)', (json.dumps(value, ensure_ascii=False),))

    async def run(self, *, once=False):
        if once and self.mytishchi:
            self.client.close()
            raise ValueError('Второй раунд запускается постоянным сервисом')
        initialize_database(self.settings.database_path)
        try:
            self.lock.acquire()
        except Exception:
            self.client.close()
            raise
        self.previous = read_status(self.settings.database_path)
        tasks = [asyncio.create_task(self.delivery.run())]
        next_tick = 0.0
        loop = asyncio.get_running_loop()
        try:
            if self.mytishchi:
                initialize_mytishchi_storage(self.settings.database_path)
                with sqlite3.connect(self.settings.database_path) as connection:
                    self.mytishchi_previously_sent = connection.execute(
                        f"SELECT 1 FROM {self.mytishchi.tables.batches} WHERE state = 'done' LIMIT 1"
                    ).fetchone() is not None
                self.orders.initialize()
                await asyncio.to_thread(self.orders.poll)
                tasks.append(asyncio.create_task(self.mytishchi.run()))
                tasks.append(asyncio.create_task(self.orders.run()))
            while True:
                if loop.time() >= next_tick:
                    await self.tick()
                    next_tick = loop.time() + self.interval
                self.save_status()
                if once and self.accepted_id and self.accepted_id == self.current_id and self.allowed() and self.delivery.completed_generation == self.delivery.generation and not self.delivery.pending and not self.delivery._in_pass:
                    checked = self.delivery.last_clean_reconciliation_started
                    response = self.delivery.last_response_at
                    with sqlite3.connect(self.settings.database_path) as connection:
                        uncertain = connection.execute("SELECT 1 FROM delivery_batches WHERE state IN ('sending', 'uncertain') LIMIT 1").fetchone()
                    if not uncertain or (checked is not None and (response is None or checked >= response)):
                        return
                for task in tasks:
                    if task.done():
                        await task
                        raise RuntimeError('Фоновая обработка остановилась')
                if self.catalog_task and self.catalog_task.done() and not self.catalog_task.cancelled():
                    error = self.catalog_task.exception()
                    if error:
                        raise RuntimeError('Обработка каталога остановилась') from error
                await asyncio.sleep(min(0.25, max(0.01, next_tick - loop.time())))
        finally:
            if self.catalog_task:
                self.catalog_task.cancel()
                await asyncio.gather(self.catalog_task, return_exceptions=True)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            try:
                self.save_status()
            finally:
                try:
                    self.client.close()
                finally:
                    self.lock.release()


def read_status(path):
    with sqlite3.connect(path) as connection:
        try:
            row = connection.execute('SELECT payload FROM runtime_status WHERE id = 1').fetchone()
        except sqlite3.OperationalError:
            return {}
    return json.loads(row[0]) if row else {}
