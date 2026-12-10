import asyncio
import hashlib
import json
import logging
import re
import sqlite3
import uuid
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import quote

import httpx

from app.config import ROUND2_WAREHOUSES

logger = logging.getLogger('uvicorn.error')
ARTICLES = {'TS-0156', 'TS-0264'}
WAREHOUSES = set(ROUND2_WAREHOUSES.values())
WAITING_FOR_STOCKS = 'ожидание первой записи остатков в Мытищи'
CODE_PATTERN = re.compile(r'01([0-9]{14})21([!-~]+)(?:\x1d[!-~]+)*')
SGTIN_ACCEPTED = {'filled', 'sgtinIntroduced', 'sgtinSoldB2B'}
SGTIN_PENDING = {'required', 'pending', 'deadlineExceeded'}
SGTIN_REJECTED = {
    'invalid', 'sgtinInvalidFormat', 'sgtinNoGS', 'sgtinHasInvalidSymbols',
    'sgtinHasNonLatinSymbols', 'sgtinInvalidPattern', 'sgtinNotFound', 'sgtinEmitted',
    'sgtinApplied', 'sgtinWrittenOff', 'sgtinRetired', 'sgtinWithdrawn',
    'sgtinDisaggregated', 'sgtinDisaggregation', 'sgtinAppliedNotPaid',
}


@dataclass(frozen=True)
class MarkingCode:
    gtin: str
    identity: str
    value: str = field(repr=False)


def parse_code(value: str) -> MarkingCode:
    match = CODE_PATTERN.fullmatch(value)
    if not match:
        raise ValueError('Некорректный формат кода маркировки')
    gtin, serial = match.groups()
    identity = hashlib.sha256(f'{gtin}:{serial}'.encode()).hexdigest()
    return MarkingCode(gtin, identity, value)


def parse_codes(content: str) -> dict[str, MarkingCode]:
    codes = {}
    for line in content.split('\n'):
        value = line.strip(' \t\r')
        if value:
            code = parse_code(value)
            codes.setdefault(code.identity, code)
    if not codes:
        raise ValueError('Файл кодов маркировки пуст')
    return codes


def read_codes(path: Path) -> dict[str, MarkingCode]:
    return parse_codes(path.read_text(encoding='utf-8-sig'))


class MarkedOrders:
    def __init__(self, path, client, codes_path=None, *, codes_content=None, ready=lambda: True, interval=6):
        self.path, self.client, self.codes_path = path, client, codes_path
        self._codes_content = codes_content
        self.ready, self.interval = ready, interval
        self.observed_orders = False
        self.status = {'waiting': WAITING_FOR_STOCKS,
                       'available_codes': 0, 'supplies': [], 'orders': []}

    @contextmanager
    def _database(self):
        connection = sqlite3.connect(self.path)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                yield connection
        finally:
            connection.close()

    def initialize(self):
        with self._database() as db:
            db.executescript('''
                CREATE TABLE IF NOT EXISTS fbs_supplies (
                    group_key TEXT PRIMARY KEY, warehouse_id INTEGER NOT NULL,
                    name TEXT UNIQUE NOT NULL, supply_id TEXT UNIQUE
                );
                CREATE TABLE IF NOT EXISTS fbs_orders (
                    order_id INTEGER PRIMARY KEY, article TEXT NOT NULL, warehouse_id INTEGER NOT NULL,
                    group_key TEXT NOT NULL, code_id TEXT UNIQUE NOT NULL,
                    state TEXT NOT NULL, detail TEXT
                );
            ''')

    async def run(self):
        while True:
            await asyncio.to_thread(self.poll)
            await asyncio.sleep(self.interval)

    def poll(self):
        waiting, held, codes = None, [], {}
        try:
            response = self.client.fbs_request('GET', '/api/v3/orders/new')
            new_orders = self._new_orders(response)
            self.observed_orders = True
            if self.ready():
                codes = (parse_codes(self._codes_content) if self._codes_content is not None
                         else read_codes(self.codes_path))
                held = self._reserve_orders(new_orders, codes)
                self._process_orders(new_orders, codes)
            else:
                waiting = WAITING_FOR_STOCKS
                held = [
                    {'id': order_id, 'article': order['article'], 'warehouse_id': order['warehouseId'],
                     'state': 'observed', 'detail': waiting, 'supply_id': None}
                    for order_id, order in new_orders.items() if self._target_order(order)
                ]
        except (httpx.HTTPError, OSError, ValueError, sqlite3.Error) as error:
            waiting = self._error(error)
            logger.warning('Проход FBS отложен: %s', waiting)
        self._publish(codes, held, waiting)

    @staticmethod
    def _new_orders(response):
        entries = response.get('orders') if isinstance(response, dict) else None
        if not isinstance(entries, list) or not all(isinstance(order, dict) for order in entries):
            raise ValueError('Некорректный список сборочных заданий WB')
        return {order['id']: order for order in entries
                if type(order.get('id')) is int and order['id'] > 0}

    def _reserve_orders(self, new_orders, codes):
        held = []
        with self._database() as db:
            existing = {row['order_id']: row['code_id'] for row in
                        db.execute('SELECT order_id, code_id FROM fbs_orders')}
            used = set(existing.values())
            chosen = db.execute('SELECT group_key FROM fbs_supplies LIMIT 1').fetchone()
            if chosen is None:
                chosen = db.execute('SELECT group_key FROM fbs_orders ORDER BY order_id LIMIT 1').fetchone()
            active_group = chosen['group_key'] if chosen else None
            for order_id, order in sorted(new_orders.items()):
                article, warehouse = order.get('article'), order.get('warehouseId')
                if order_id in existing or not self._target_order(order):
                    continue
                required = order.get('requiredMeta') or []
                optional = order.get('optionalMeta') or []
                sku_gtins = {sku.zfill(14) for sku in order.get('skus') or []
                             if isinstance(sku, str) and re.fullmatch(r'[0-9]{8,14}', sku)}
                code = next((code for code in codes.values()
                             if code.identity not in used and code.gtin in sku_gtins), None)
                group = self._group(order)
                if 'sgtin' not in required and 'sgtin' not in optional:
                    reason = 'WB не разрешает SGTIN для задания'
                elif group is None:
                    reason = 'нет признаков совместимости поставки'
                elif active_group is not None and group != active_group:
                    reason = 'задание несовместимо с единственной поставкой'
                elif code is None:
                    reason = 'нет свободного кода с GTIN задания'
                else:
                    db.execute('INSERT INTO fbs_orders VALUES (?, ?, ?, ?, ?, ?, NULL)',
                               (order_id, article, warehouse, group, code.identity, 'reserved'))
                    used.add(code.identity)
                    active_group = group
                    continue
                held.append({'id': order_id, 'article': article, 'warehouse_id': warehouse,
                             'state': 'held', 'detail': reason, 'supply_id': None})
        return held

    @staticmethod
    def _target_order(order):
        return (order.get('article') in ARTICLES and order.get('warehouseId') in WAREHOUSES
                and order.get('deliveryType', 'fbs') == 'fbs')

    @staticmethod
    def _group(order):
        cargo = order.get('cargoType')
        cross_border = order.get('crossBorderType', 0)
        options = order.get('options') or {}
        if (type(cargo) not in (int, str) or not cargo
                or type(cross_border) not in (int, str, bool) or not isinstance(options, dict)):
            return None
        b2b = options.get('isB2B', order.get('isB2b', False))
        if type(b2b) is not bool:
            return None
        return json.dumps([order['warehouseId'], cargo, cross_border, b2b])

    def _process_orders(self, new_orders, codes):
        groups = defaultdict(list)
        with self._database() as db:
            for row in db.execute("SELECT * FROM fbs_orders WHERE state NOT IN ('linked', 'blocked') ORDER BY order_id"):
                groups[row['group_key']].append(row)
        for group, rows in groups.items():
            try:
                if any(row['order_id'] in new_orders for row in rows):
                    supply = self._supply(group, rows[0]['warehouse_id'])
                else:
                    with self._database() as db:
                        saved = db.execute('SELECT supply_id FROM fbs_supplies WHERE group_key = ?', (group,)).fetchone()
                    supply = saved['supply_id'] if saved else None
                if supply:
                    self._add_orders(supply, rows, new_orders)
            except (httpx.HTTPError, ValueError) as error:
                for row in rows:
                    self._record_detail(row['order_id'], self._error(error))
                continue
            for row in rows:
                order_id, code_id = row['order_id'], row['code_id']
                with self._database() as db:
                    state = db.execute('SELECT state FROM fbs_orders WHERE order_id = ?', (order_id,)).fetchone()['state']
                if state not in ('added', 'sent'):
                    continue
                if code_id not in codes:
                    self._record_detail(order_id, 'зарезервированный код отсутствует в файле')
                    continue
                try:
                    self._link(order_id, codes[code_id], state)
                except (httpx.HTTPError, ValueError) as error:
                    self._record_detail(order_id, self._error(error))

    def _supply(self, group, warehouse):
        with self._database() as db:
            existing = db.execute('SELECT group_key, name, supply_id FROM fbs_supplies LIMIT 1').fetchone()
            if existing and existing['group_key'] != group:
                raise ValueError('Задание несовместимо с единственной поставкой')
            if existing is None:
                name = f'Маркировка {warehouse} {uuid.uuid4().hex[:12]}'
                db.execute('INSERT INTO fbs_supplies VALUES (?, ?, ?, NULL)', (group, warehouse, name))
        if existing and existing['supply_id']:
            return existing['supply_id']
        if existing:
            supply = self._find_supply(existing['name'])
        else:
            try:
                result = self.client.fbs_request('POST', '/api/v3/supplies', {'name': name}, status=201)
            except httpx.HTTPStatusError as error:
                if error.response.status_code in {400, 401, 402, 403, 404, 405, 422, 429}:
                    with self._database() as db:
                        db.execute('DELETE FROM fbs_supplies WHERE group_key = ?', (group,))
                raise
            supply = result.get('id') if isinstance(result, dict) else None
        if not isinstance(supply, str) or not re.fullmatch(r'WB-GI-[0-9]+', supply):
            raise ValueError('Требуется сверка создания поставки WB')
        with self._database() as db:
            db.execute('UPDATE fbs_supplies SET supply_id = ? WHERE group_key = ?', (supply, group))
        logger.info('Поставка WB %s, склад %d', supply, warehouse)
        return supply

    def _find_supply(self, name):
        next_page = 0
        seen = set()
        while next_page not in seen:
            seen.add(next_page)
            try:
                data = self.client.fbs_request('GET', '/api/v3/supplies',
                                               params={'limit': 100, 'next': next_page})
            except httpx.HTTPStatusError as error:
                if error.response.status_code in (404, 405, 501):
                    raise ValueError(f'Требуется сверка создания поставки {name}') from None
                raise
            if not isinstance(data, dict) or not isinstance(data.get('supplies'), list):
                raise ValueError('Некорректный ответ списка поставок WB')
            for supply in data['supplies']:
                if isinstance(supply, dict) and supply.get('name') == name:
                    return supply.get('id')
            next_page = data.get('next')
            if type(next_page) is not int or next_page == 0:
                break
        raise ValueError(f'Требуется сверка создания поставки {name}')

    def _add_orders(self, supply, rows, new_orders):
        pending = [row for row in rows if row['state'] in ('reserved', 'adding')]
        path_supply = quote(supply, safe='')
        uncertain = [row['order_id'] for row in pending
                     if row['state'] == 'adding' and row['order_id'] not in new_orders]
        if uncertain:
            try:
                data = self.client.fbs_request('GET', f'/api/marketplace/v3/supplies/{path_supply}/order-ids')
                members = set(data['orderIds'])
            except httpx.HTTPStatusError as error:
                if error.response.status_code not in (404, 405, 501):
                    raise
                members = set()
            except (KeyError, TypeError):
                raise ValueError('Некорректный ответ заданий поставки WB') from None
            for order_id in uncertain:
                if order_id in members:
                    self._set_state(order_id, 'added')
                else:
                    self._record_detail(order_id, 'ожидание подтверждения задания в поставке')

        candidates = [row['order_id'] for row in pending if row['order_id'] in new_orders]
        for offset in range(0, len(candidates), 100):
            batch = candidates[offset:offset + 100]
            with self._database() as db:
                db.executemany("UPDATE fbs_orders SET state = 'adding', detail = NULL WHERE order_id = ?",
                               ((order_id,) for order_id in batch))
            self.client.fbs_request('PATCH', f'/api/marketplace/v3/supplies/{path_supply}/orders',
                                    {'orders': batch}, status=204)
            with self._database() as db:
                db.executemany("UPDATE fbs_orders SET state = 'added' WHERE order_id = ?",
                               ((order_id,) for order_id in batch))

    def _link(self, order_id, code, state):
        data = self.client.fbs_request('POST', '/api/marketplace/v3/orders/meta', {'orders': [order_id]})
        if not isinstance(data, dict) or not isinstance(data.get('orders'), list):
            raise ValueError('Некорректный ответ маркировки WB')
        entry = next((order for order in data['orders']
                      if isinstance(order, dict) and order.get('id') == order_id), {})
        if entry.get('isError'):
            self._record_detail(order_id, 'WB вернул ошибку чтения метаданных задания')
            return
        meta = next((item for item in entry.get('metaDetails') or []
                     if isinstance(item, dict) and item.get('key') == 'sgtin'), None)
        if meta is None:
            self._record_detail(order_id, 'WB пока не возвращает поле SGTIN')
            return
        value = meta.get('value')
        if value:
            current = value if isinstance(value, list) else [value]
            try:
                matches = len(current) == 1 and parse_code(current[0]).identity == code.identity
            except (TypeError, ValueError):
                matches = False
            if matches:
                decision = meta.get('decision')
                if isinstance(decision, str) and decision in SGTIN_ACCEPTED:
                    self._set_state(order_id, 'linked', f'Статус проверки WB: {decision}')
                    logger.info('SGTIN подтверждён чтением WB для задания %d', order_id)
                elif isinstance(decision, str) and decision in SGTIN_REJECTED:
                    self._set_state(order_id, 'blocked', f'WB отклонил код: {decision}')
                else:
                    detail = (f'Статус проверки WB: {decision}'
                              if isinstance(decision, str) and decision in SGTIN_PENDING
                              else 'код прочитан, результат проверки WB ещё не подтверждён')
                    self._set_state(order_id, 'sent', detail)
            else:
                self._set_state(order_id, 'blocked', 'в WB уже указан другой код маркировки')
            return
        if state == 'sent':
            self._record_detail(order_id, 'ожидание подтверждения SGTIN чтением WB')
            return
        self.client.fbs_request('PUT', f'/api/v3/orders/{order_id}/meta/sgtin',
                                {'sgtins': [code.value]}, status=204)
        self._set_state(order_id, 'sent', 'ожидание подтверждения SGTIN чтением WB')
        logger.info('SGTIN передан WB для задания %d', order_id)

    def _record_detail(self, order_id, detail):
        with self._database() as db:
            db.execute('UPDATE fbs_orders SET detail = ? WHERE order_id = ?', (detail, order_id))

    def _set_state(self, order_id, state, detail=None):
        with self._database() as db:
            db.execute('UPDATE fbs_orders SET state = ?, detail = ? WHERE order_id = ?', (state, detail, order_id))

    def _publish(self, codes, held, waiting):
        try:
            with self._database() as db:
                supplies = [dict(row) for row in db.execute('''
                    SELECT supply_id AS id, name, warehouse_id FROM fbs_supplies ORDER BY warehouse_id, name
                ''')]
                orders = [dict(row) for row in db.execute('''
                    SELECT o.order_id AS id, o.article, o.warehouse_id, o.state, o.detail, s.supply_id
                    FROM fbs_orders o LEFT JOIN fbs_supplies s USING (group_key) ORDER BY o.order_id
                ''')]
                used = {row['code_id'] for row in db.execute('SELECT code_id FROM fbs_orders')}
        except sqlite3.Error as error:
            self.status = {**self.status, 'waiting': self._error(error)}
            return
        self.status = {'waiting': waiting, 'available_codes': len(codes.keys() - used),
                       'supplies': supplies, 'orders': orders + held,
                       'last_pass': datetime.now(timezone.utc).isoformat()}

    @staticmethod
    def _error(error):
        if isinstance(error, httpx.HTTPStatusError):
            return f'WB HTTP {error.response.status_code}'
        if isinstance(error, ValueError) and type(error) is ValueError and not isinstance(error, UnicodeError):
            if str(error).startswith(('Некорректный', 'Требуется сверка', 'Файл кодов', 'Задание несовместимо')):
                return str(error)
        return type(error).__name__
