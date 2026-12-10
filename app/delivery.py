import asyncio
import hashlib
import json
import logging
import sqlite3
import uuid
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable

import httpx

from app.calculation import Calculation, StockHistory, calculate
from app.config import MYTISHCHI_WAREHOUSE_ID
from app.rate_limit import StockRateLimiter, StockRequestCancelled
from app.storage import MAIN_STOCK_TABLES, MYTISHCHI_STOCK_TABLES
from app.wb_client import RequestContext, STOCK_BATCH_SIZE, WBClient

logger = logging.getLogger('uvicorn.error')


@dataclass(frozen=True)
class DeliveryStatus:
    generation: str | None
    updated: frozenset[int]
    pending: frozenset[int]
    skipped: int
    waiting: str | None
    diagnostics: tuple


class Delivery:
    """Deliver accepted calculations; the caller owns intake and freshness checks."""

    def __init__(self, path: Path, client, allowed: Callable[[], bool], *, workers: int = 20,
                 batch_size: int = STOCK_BATCH_SIZE, limiter: StockRateLimiter | None = None,
                 retry_delay: float = 1, warehouse_id=None):
        if workers < 1 or not 1 <= batch_size <= STOCK_BATCH_SIZE or retry_delay <= 0:
            raise ValueError('Некорректные параметры отправки')
        self.path, self.client, self.allowed = path, client, allowed
        self.stock_route = {'warehouse_id': warehouse_id} if warehouse_id is not None else {}
        self.tables = MYTISHCHI_STOCK_TABLES if warehouse_id == MYTISHCHI_WAREHOUSE_ID else MAIN_STOCK_TABLES
        self.workers, self.batch_size, self.retry_delay = workers, batch_size, retry_delay
        transport_limiter = client.stock_limiter if isinstance(client, WBClient) else None
        self.limiter = transport_limiter or limiter or StockRateLimiter()
        self.paced_by_transport = transport_limiter is not None
        self.history = StockHistory(path, self.tables)
        self.generation = None
        self.plan = None
        self.updated = set()
        self.pending = set()
        self.waiting = None
        self._changed = asyncio.Event()
        self._state_lock = asyncio.Lock()
        self._size_locks = {}
        self._workers = asyncio.Semaphore(workers)
        self._active = set()
        self._sending = set()
        self._in_pass = False
        self._source = None
        self._stopping = False
        self._stop_monitor = asyncio.Event()
        self.last_response_at = None
        self.last_checked_at = None
        self.completed_generation = None
        self.last_error = {}
        self.last_clean_reconciliation_started = None

    async def submit(self, generation: str, plan: Calculation) -> None:
        await self._submit(generation, plan, None)

    async def submit_intake(self, generation, intake, catalog):
        plan = calculate(intake, catalog, self.history.known())
        payload = {'stocks': intake.stocks, 'errors': [asdict(error) for error in intake.errors]}
        digest = hashlib.sha256(json.dumps(payload, sort_keys=True, ensure_ascii=False).encode()).hexdigest()
        with sqlite3.connect(self.path) as connection:
            existing = connection.execute(f'SELECT digest FROM {self.tables.sources} WHERE source_id = ?', (generation,)).fetchone()
            if existing and existing[0] != digest:
                raise ValueError('Идентификатор выгрузки уже используется')
            rows = connection.execute(f'SELECT attempt_id, size_id, amount, contributions FROM {self.tables.attempts} WHERE attempt_id = ? OR substr(attempt_id, 1, ?) = ?',
                                      (generation, len(generation) + 1, generation + ':')).fetchall()
        revisions = {}
        for attempt, size, amount, values in rows:
            revisions.setdefault(attempt, {})[int(size)] = (int(amount), json.loads(values))
        expected = {size: (amount, plan.contributions[size]) for size, amount in plan.amounts.items()}
        if self._source and self._source[0] == generation and self.plan == plan:
            attempt = self.generation
        else:
            attempt = next((key for key, value in revisions.items() if value == expected), None)
            if attempt is None:
                attempt = f'{generation}:{uuid.uuid4().hex}' if existing else generation
        await self._submit(attempt, plan, (generation, intake, catalog), source_digest=digest)

    async def _refresh_source(self):
        if self._source:
            source = self._source
            generation, intake, catalog = source
            recalculated = calculate(intake, catalog, self.history.known())
            if recalculated != self.plan:
                await self._submit(f'{generation}:{uuid.uuid4().hex}', recalculated, source, expected_source=source)

    async def _submit(self, generation: str, plan: Calculation, source, *, expected_source=None, source_digest=None) -> None:
        if not generation:
            raise ValueError('Нужен идентификатор выгрузки')
        async with self._state_lock:
            if expected_source is not None and self._source is not expected_source:
                return
            if source_digest is not None:
                with sqlite3.connect(self.path) as connection:
                    existing = connection.execute(f'SELECT digest FROM {self.tables.sources} WHERE source_id = ?', (source[0],)).fetchone()
                    if existing and existing[0] != source_digest:
                        raise ValueError('Идентификатор выгрузки уже используется')
            if generation == self.generation:
                if plan != self.plan:
                    raise ValueError('Идентификатор выгрузки уже используется')
                self._source = source
                return
            if plan.amounts:
                with sqlite3.connect(self.path) as connection:
                    rows = connection.execute(f'SELECT size_id, amount, contributions FROM {self.tables.attempts} WHERE attempt_id = ?', (generation,)).fetchall()
                if rows:
                    existing = {int(size): (int(amount), json.loads(values)) for size, amount, values in rows}
                    expected = {size: (amount, plan.contributions[size]) for size, amount in plan.amounts.items()}
                    if existing != expected:
                        raise ValueError('Идентификатор выгрузки уже используется')
                else:
                    self.history.save_attempt(generation, plan)
            if source_digest is not None:
                with sqlite3.connect(self.path) as connection:
                    connection.execute(f'INSERT OR IGNORE INTO {self.tables.sources} VALUES (?, ?)', (source[0], source_digest))
            self.generation, self.plan = generation, plan
            self.completed_generation = None
            self.last_error = {}
            self._source = source
            self.updated = set()
            self.pending = set(plan.amounts)
            self._changed.set()
            logger.info('Принята выгрузка %s', generation)

    def status(self) -> DeliveryStatus:
        amounts = self.plan.amounts if self.plan else {}
        diagnostics = self.plan.diagnostics if self.plan else ()
        skipped = {('size', size) for item in diagnostics for size in item.sizes if size not in amounts}
        skipped.update(('barcode', item.barcode) for item in diagnostics if not item.sizes)
        waiting = self.waiting
        if self.paced_by_transport and self.pending and self.limiter.delay() > 0:
            waiting = 'ожидание лимита WB'
        return DeliveryStatus(self.generation, frozenset(self.updated), frozenset(self.pending),
                              len(skipped), waiting, diagnostics)

    def _record(self, batch_id, generation, amounts, state):
        with sqlite3.connect(self.path) as connection:
            connection.execute(f'INSERT INTO {self.tables.batches} (batch_id, generation, amounts, state) VALUES (?, ?, ?, ?)',
                               (batch_id, generation, json.dumps(amounts), state))

    def _finish(self, batch_id, state):
        with sqlite3.connect(self.path) as connection:
            connection.execute(f'UPDATE {self.tables.batches} SET state = ? WHERE batch_id = ?', (state, batch_id))

    def _uncertain(self):
        with sqlite3.connect(self.path) as connection:
            return [(batch, generation, {int(k): v for k, v in json.loads(values).items()})
                    for batch, generation, values in connection.execute(
                        f"SELECT batch_id, generation, amounts FROM {self.tables.batches} WHERE state IN ('sending', 'uncertain')")]

    async def _call(self, method, *args, **kwargs):
        try:
            return await asyncio.to_thread(method, *args, **kwargs)
        except httpx.HTTPStatusError as error:
            if not self.paced_by_transport:
                await self.limiter.penalize(error.response.status_code, error.response.headers)
            raise

    async def _wait_to_reconcile(self):
        permit = asyncio.create_task(self.limiter.acquire())
        stop = asyncio.create_task(self._stop_monitor.wait())
        try:
            await asyncio.wait((permit, stop), return_when=asyncio.FIRST_COMPLETED)
            return not self._stop_monitor.is_set()
        finally:
            for task in (permit, stop):
                if not task.done():
                    task.cancel()
            await asyncio.gather(permit, stop, return_exceptions=True)

    async def reconcile(self):
        started = datetime.now(timezone.utc)
        successful = True
        mismatch = False
        uncertain = self._uncertain()
        all_sizes = sorted({size for _, _, amounts in uncertain for size in amounts})
        history_changed = False
        for offset in range(0, len(all_sizes), STOCK_BATCH_SIZE):
            sizes = all_sizes[offset:offset + STOCK_BATCH_SIZE]
            if not self.paced_by_transport and not await self._wait_to_reconcile():
                return False, mismatch
            try:
                context = RequestContext(self.generation, 'reconcile', may_start=lambda: not self._stopping)
                actual = await self._call(self.client.get_stocks, sizes, context, **self.stock_route)
            except StockRequestCancelled:
                return False, mismatch
            except (httpx.HTTPError, ValueError) as error:
                logger.warning('Сверка отложена: %s', type(error).__name__)
                successful = False
                continue
            logger.info('Сверка: получено %d из %d размеров', len(actual), len(sizes))
            self.last_checked_at = datetime.now(timezone.utc)
            with sqlite3.connect(self.path) as connection:
                for batch, generation, amounts in uncertain:
                    observed = {size: actual[size] for size in sizes if size in amounts and size in actual}
                    if not set(sizes).intersection(amounts):
                        continue
                    previous = connection.execute(f'SELECT observed FROM {self.tables.batches} WHERE batch_id = ?', (batch,)).fetchone()[0]
                    merged = json.loads(previous) if previous else {}
                    merged.update({str(size): value for size, value in observed.items()})
                    connection.execute(f'UPDATE {self.tables.batches} SET checked_at = ?, observed = ? WHERE batch_id = ?',
                                       (datetime.now(timezone.utc).isoformat(), json.dumps(merged), batch))
                    for size, value in observed.items():
                        if value != amounts[size] or size in self._sending:
                            continue
                        row = connection.execute(f'SELECT contributions FROM {self.tables.attempts} WHERE attempt_id = ? AND size_id = ?',
                                                 (generation, str(size))).fetchone()
                        if row:
                            for barcode, contribution in json.loads(row[0]).items():
                                if contribution is not None:
                                    cursor = connection.execute(f'INSERT OR IGNORE INTO {self.tables.barcodes} (barcode, size_id) VALUES (?, ?)', (barcode, str(size)))
                                    history_changed = history_changed or cursor.rowcount > 0
            current = self.plan.amounts if self.plan else {}
            mismatch = any(size in current and size not in self._sending and actual.get(size) != current[size] for size in sizes) or mismatch
        if history_changed:
            await self._refresh_source()
        if successful and not mismatch:
            self.last_clean_reconciliation_started = started
        # A read cannot prove that a timed-out request will not apply later.
        return successful, mismatch

    async def _acquire_for_generation(self, generation):
        if self._stopping or generation != self.generation or self._changed.is_set():
            return False
        acquire = asyncio.create_task(self.limiter.acquire())
        self.waiting = 'ожидание лимита WB'
        changed = asyncio.create_task(self._changed.wait())
        try:
            done, _ = await asyncio.wait((acquire, changed), return_when=asyncio.FIRST_COMPLETED)
            return acquire in done and generation == self.generation and not self._changed.is_set()
        finally:
            for task in (acquire, changed):
                if not task.done():
                    task.cancel()
            await asyncio.gather(acquire, changed, return_exceptions=True)
            if self.waiting == 'ожидание лимита WB':
                self.waiting = None

    async def _enter(self, resource, generation):
        if self._stopping or generation != self.generation or self._changed.is_set():
            return False
        acquire = asyncio.create_task(resource.acquire())
        changed = asyncio.create_task(self._changed.wait())
        try:
            done, _ = await asyncio.wait((acquire, changed), return_when=asyncio.FIRST_COMPLETED)
            acquired = acquire in done and not acquire.cancelled() and acquire.exception() is None
            if acquired and (generation != self.generation or self._changed.is_set()):
                resource.release()
                return False
            return acquired
        finally:
            for task in (acquire, changed):
                if not task.done():
                    task.cancel()
            await asyncio.gather(acquire, changed, return_exceptions=True)

    async def _send(self, generation, amounts):
        locks = [self._size_locks.setdefault(size, asyncio.Lock()) for size in sorted(amounts)]
        acquired = []
        sending = False
        try:
            for lock in locks:
                if not await self._enter(lock, generation):
                    return False
                acquired.append(lock)
            if not await self._enter(self._workers, generation):
                return False
            acquired.append(self._workers)
            if not self.paced_by_transport and not await self._acquire_for_generation(generation):
                return False
            async with self._state_lock:
                if self._stopping or generation != self.generation or not self.allowed():
                    logger.info('Отмена пакета устаревшей или недопустимой выгрузки %s', generation)
                    return False
                batch = uuid.uuid4().hex
                self._record(batch, generation, amounts, 'sending')
                self._sending.update(amounts)
                sending = True
            try:
                def may_start():
                    return not self._stopping and generation == self.generation and self.allowed() and generation == self.generation

                def send_if_allowed():
                    if not may_start():
                        return False
                    self.client.put_stocks(amounts, RequestContext(generation, batch, may_start=may_start),
                                           **self.stock_route)
                    return True

                if not await self._call(send_if_allowed):
                    self._finish(batch, 'cancelled')
                    return False
            except StockRequestCancelled:
                self._finish(batch, 'cancelled')
                return False
            except (httpx.HTTPError, ValueError) as error:
                known_failure = isinstance(error, httpx.HTTPStatusError) and 400 <= error.response.status_code < 500
                self._finish(batch, 'failed' if known_failure else 'uncertain')
                logger.warning('Ошибка пакета %s: %s', batch, type(error).__name__)
                if generation == self.generation:
                    reason = f'HTTP {error.response.status_code}' if isinstance(error, httpx.HTTPStatusError) else type(error).__name__
                    self.last_error.update({size: reason for size in amounts})
                return False
            self.last_response_at = datetime.now(timezone.utc)
            pending = self.history.pending(generation)
            confirmed = set(amounts) & pending.keys()
            if confirmed:
                self.history.confirm(generation, confirmed, overwrite=generation == self.generation)
            self._finish(batch, 'done')
            async with self._state_lock:
                if self.generation == generation:
                    self.updated.update(amounts)
                    self.pending.difference_update(amounts)
                    for size in amounts:
                        self.last_error.pop(size, None)
            if confirmed:
                await self._refresh_source()
            return True
        finally:
            if sending:
                self._sending.difference_update(amounts)
            for resource in reversed(acquired):
                resource.release()

    async def _monitor(self):
        while not self._stop_monitor.is_set():
            if self._uncertain():
                _, mismatch = await self.reconcile()
                if mismatch and not self._in_pass:
                    logger.warning('Обнаружено расхождение WB, повтор актуальной выгрузки')
                    if self.plan:
                        self.pending.update(self.plan.amounts)
                    self.completed_generation = None
                    self._changed.set()
            try:
                await asyncio.wait_for(self._stop_monitor.wait(), timeout=self.retry_delay)
            except TimeoutError:
                pass

    async def run(self):
        self._stopping = False
        self._stop_monitor.clear()
        monitor = asyncio.create_task(self._monitor())
        runner = asyncio.create_task(self._run())
        try:
            done, _ = await asyncio.wait((monitor, runner), return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                await task
            raise RuntimeError('Координатор отправки неожиданно остановился')
        finally:
            self._stopping = True
            self._changed.set()
            self._stop_monitor.set()
            runner.cancel()
            await asyncio.gather(runner, monitor, return_exceptions=True)
            if self._active:
                await asyncio.gather(*self._active, return_exceptions=True)

    async def _run(self):
        while True:
            self._changed.clear()
            generation, plan = self.generation, self.plan
            if not generation or plan is None:
                self.waiting = 'ожидание выгрузки'
                await self._changed.wait()
                continue
            if not self.allowed():
                self.waiting = 'нет допустимой свежей выгрузки'
                await self._pause()
                continue
            ordered = sorted(plan.amounts, key=lambda size: (plan.amounts[size] != 0, size))
            self._in_pass = True
            zero = [size for size in ordered if plan.amounts[size] == 0]
            nonzero = [size for size in ordered if plan.amounts[size] != 0]
            failed = False
            for group in (zero, nonzero):
                available = [size for size in group if not self._size_locks.get(size, asyncio.Lock()).locked()]
                blocked = [size for size in group if size not in available]
                batches = [{size: plan.amounts[size] for size in part[i:i + self.batch_size]}
                           for part in (available, blocked) for i in range(0, len(part), self.batch_size)]
                self.waiting = None
                jobs = [asyncio.create_task(self._send(generation, batch)) for batch in batches]
                self._active.update(jobs)
                for job in jobs:
                    job.add_done_callback(self._active.discard)
                if jobs:
                    completion = asyncio.gather(*jobs, return_exceptions=True)
                    changed = asyncio.create_task(self._changed.wait())
                    done, _ = await asyncio.wait((completion, changed), return_when=asyncio.FIRST_COMPLETED)
                    if changed in done and self._changed.is_set():
                        failed = True
                    else:
                        results = await completion
                        failed = not all(result is True for result in results)
                    changed.cancel()
                    await asyncio.gather(changed, return_exceptions=True)
                if failed:
                    break
            self._in_pass = False
            if failed:
                if generation == self.generation:
                    self.pending.update(plan.amounts)
                    self.completed_generation = None
                self.waiting = 'ожидание повтора'
                await self._pause()
            else:
                self.waiting = None
                self.last_error = {}
                self.completed_generation = generation
                logger.info('Выгрузка %s отправлена', generation)
                await self._changed.wait()

    async def _pause(self):
        try:
            await asyncio.wait_for(self._changed.wait(), timeout=self.retry_delay)
        except TimeoutError:
            pass
