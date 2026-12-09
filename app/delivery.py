import asyncio
import json
import logging
import sqlite3
import uuid
from dataclasses import dataclass
from pathlib import Path
from typing import Callable

import httpx

from app.calculation import Calculation, StockHistory
from app.rate_limit import StockRateLimiter
from app.wb_client import RequestContext, STOCK_BATCH_SIZE

logger = logging.getLogger('uvicorn.error')


@dataclass(frozen=True)
class DeliveryStatus:
    generation: str | None
    updated: frozenset[int]
    pending: frozenset[int]
    skipped: int
    waiting: str | None


class Delivery:
    """Deliver accepted calculations; the caller owns intake and freshness checks."""

    def __init__(self, path: Path, client, allowed: Callable[[], bool], *, workers: int = 20,
                 batch_size: int = STOCK_BATCH_SIZE, limiter: StockRateLimiter | None = None,
                 retry_delay: float = 1):
        if workers < 1 or not 1 <= batch_size <= STOCK_BATCH_SIZE or retry_delay <= 0:
            raise ValueError('Некорректные параметры отправки')
        self.path, self.client, self.allowed = path, client, allowed
        self.workers, self.batch_size, self.retry_delay = workers, batch_size, retry_delay
        self.limiter = limiter or StockRateLimiter()
        self.history = StockHistory(path)
        self.generation = None
        self.plan = None
        self.updated = set()
        self.waiting = None
        self._changed = asyncio.Event()
        self._state_lock = asyncio.Lock()
        self._size_locks = {}

    async def submit(self, generation: str, plan: Calculation) -> None:
        if not generation:
            raise ValueError('Нужен идентификатор выгрузки')
        async with self._state_lock:
            if generation == self.generation:
                if plan != self.plan:
                    raise ValueError('Идентификатор выгрузки уже используется')
                return
            if plan.amounts:
                with sqlite3.connect(self.path) as connection:
                    rows = connection.execute('SELECT size_id, amount, contributions FROM stock_attempts WHERE attempt_id = ?', (generation,)).fetchall()
                if rows:
                    existing = {int(size): (int(amount), json.loads(values)) for size, amount, values in rows}
                    expected = {size: (amount, plan.contributions[size]) for size, amount in plan.amounts.items()}
                    if existing != expected:
                        raise ValueError('Идентификатор выгрузки уже используется')
                else:
                    self.history.save_attempt(generation, plan)
            self.generation, self.plan = generation, plan
            self.updated = set()
            self._changed.set()
            logger.info('Принята выгрузка %s', generation)

    def status(self) -> DeliveryStatus:
        amounts = self.plan.amounts if self.plan else {}
        return DeliveryStatus(self.generation, frozenset(self.updated), frozenset(amounts.keys() - self.updated),
                              len(self.plan.diagnostics) if self.plan else 0, self.waiting)

    def _record(self, batch_id, generation, amounts, state):
        with sqlite3.connect(self.path) as connection:
            connection.execute('INSERT INTO delivery_batches VALUES (?, ?, ?, ?)',
                               (batch_id, generation, json.dumps(amounts), state))

    def _finish(self, batch_id, state):
        with sqlite3.connect(self.path) as connection:
            connection.execute('UPDATE delivery_batches SET state = ? WHERE batch_id = ?', (state, batch_id))

    def _uncertain(self):
        with sqlite3.connect(self.path) as connection:
            return [(batch, generation, {int(k): v for k, v in json.loads(values).items()})
                    for batch, generation, values in connection.execute(
                        "SELECT batch_id, generation, amounts FROM delivery_batches WHERE state IN ('sending', 'uncertain')")]

    async def _call(self, method, *args):
        try:
            return await asyncio.to_thread(method, *args)
        except httpx.HTTPStatusError as error:
            await self.limiter.penalize(error.response.status_code, error.response.headers)
            raise

    async def reconcile(self):
        for batch, generation, amounts in self._uncertain():
            await self.limiter.acquire()
            try:
                actual = await self._call(self.client.get_stocks, list(amounts), RequestContext(generation, batch))
            except (httpx.HTTPError, ValueError) as error:
                logger.warning('Сверка %s отложена: %s', batch, type(error).__name__)
                return False, False
            logger.info('Сверка %s: получено %d из %d размеров', batch, len(actual), len(amounts))
            current = self.plan.amounts if self.plan else {}
            if any(size in current and actual.get(size) != current[size] for size in amounts):
                return True, True
        # A read cannot prove that a timed-out request will not apply later.
        return True, False

    async def _send(self, generation, amounts):
        locks = [self._size_locks.setdefault(size, asyncio.Lock()) for size in sorted(amounts)]
        for lock in locks:
            await lock.acquire()
        try:
            await self.limiter.acquire()
            async with self._state_lock:
                if generation != self.generation or not self.allowed():
                    logger.info('Отмена пакета устаревшей или недопустимой выгрузки %s', generation)
                    return False
                batch = uuid.uuid4().hex
                self._record(batch, generation, amounts, 'sending')
            try:
                await self._call(self.client.put_stocks, amounts, RequestContext(generation, batch))
            except (httpx.HTTPError, ValueError) as error:
                self._finish(batch, 'uncertain')
                logger.warning('Ошибка пакета %s: %s', batch, type(error).__name__)
                return False
            pending = self.history.pending(generation)
            confirmed = set(amounts) & pending.keys()
            if confirmed:
                self.history.confirm(generation, confirmed)
            self._finish(batch, 'done')
            async with self._state_lock:
                if self.generation == generation:
                    self.updated.update(amounts)
            return True
        finally:
            for lock in reversed(locks):
                lock.release()

    async def run(self):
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
            self.waiting = 'сверка'
            reconciled, _ = await self.reconcile()
            if not reconciled:
                await self._pause()
                continue
            if generation != self.generation:
                continue
            ordered = sorted(plan.amounts, key=lambda size: (plan.amounts[size] != 0, size))
            zero = [size for size in ordered if plan.amounts[size] == 0]
            nonzero = [size for size in ordered if plan.amounts[size] != 0]
            failed = False
            for group in (zero, nonzero):
                batches = [{size: plan.amounts[size] for size in group[i:i + self.batch_size]}
                           for i in range(0, len(group), self.batch_size)]
                for i in range(0, len(batches), self.workers):
                    self.waiting = None
                    results = await asyncio.gather(*(self._send(generation, batch) for batch in batches[i:i + self.workers]))
                    if not all(results) or generation != self.generation:
                        failed = True
                        break
                if failed:
                    break
            if failed:
                self.waiting = 'ожидание повтора'
                await self._pause()
            else:
                self.waiting = None
                logger.info('Выгрузка %s отправлена', generation)
                if self._uncertain():
                    while generation == self.generation and not self._changed.is_set():
                        await self._pause()
                        if self._changed.is_set():
                            break
                        ok, mismatch = await self.reconcile()
                        if ok and mismatch:
                            logger.warning('Обнаружено позднее изменение WB, повтор выгрузки %s', generation)
                            break
                else:
                    await self._changed.wait()

    async def _pause(self):
        try:
            await asyncio.wait_for(self._changed.wait(), timeout=self.retry_delay)
        except TimeoutError:
            pass
