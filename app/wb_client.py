import json
import logging
import time
from dataclasses import dataclass, field
from typing import Callable
from urllib.parse import quote, quote_plus

import httpx

from app.config import ROUND2_WAREHOUSES, Settings, WAREHOUSE_ID
from app.rate_limit import StockRateLimiter

logger = logging.getLogger('uvicorn.error')
CATALOG_PAGE_SIZE = 100
STOCK_BATCH_SIZE = 1000


@dataclass(frozen=True)
class RequestContext:
    run: str | None = None
    batch: str | None = None
    attempt: int | None = None
    may_start: Callable[[], bool] | None = field(default=None, repr=False)


class ProtocolError(ValueError):
    pass


class MaskFilter(logging.Filter):
    def __init__(self, mask):
        super().__init__()
        self.mask = mask

    def filter(self, record):
        record.msg = self.mask(record.getMessage())
        record.args = ()
        return True


class LoggingTransport(httpx.BaseTransport):
    def __init__(self, token: str, transport: httpx.BaseTransport | None = None,
                 stock_limiter: StockRateLimiter | None = None):
        self.transport = transport or httpx.HTTPTransport()
        self.stock_limiter = stock_limiter
        self.has_socket_trace = transport is None or isinstance(transport, httpx.HTTPTransport)
        self.secrets = sorted({token, quote(token, safe=''), quote_plus(token, safe=''), json.dumps(token, ensure_ascii=True)[1:-1], json.dumps(token, ensure_ascii=False)[1:-1], repr(token.encode('utf-8'))[2:-1]}, key=len, reverse=True)

    def mask(self, value: str) -> str:
        for secret in self.secrets:
            if secret:
                value = value.replace(secret, '[MASKED]')
        return value

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        context = request.extensions.get('wb_context')
        if request.extensions.get('wb_private_request'):
            response = self._send(request, context)
            logger.info('WB FBS %s %s: HTTP %d', request.method, self.mask(request.url.path), response.status_code)
            return response
        logger.info('%s', self.mask(f'WB request context={context!r} method={request.method} url={request.url} headers={list(request.headers.multi_items())!r} body={request.read()!r}'))
        try:
            response = self._send(request, context)
        except httpx.RequestError as error:
            logger.warning('%s', self.mask(f'WB response context={context!r} absent error={type(error).__name__}: {error}'))
            raise
        try:
            body = response.read()
        except httpx.RequestError as error:
            logger.warning('%s', self.mask(f'WB response context={context!r} status={response.status_code} headers={list(response.headers.multi_items())!r} body_read_error={type(error).__name__}: {error}'))
            response.close()
            raise
        logger.info('%s', self.mask(f'WB response context={context!r} status={response.status_code} headers={list(response.headers.multi_items())!r} body={body!r}'))
        return response

    def _send(self, request, context):
        limiter = self.stock_limiter
        if limiter is None or not request.extensions.get('wb_stock_request'):
            return self.transport.handle_request(request)

        allowed = context.may_start if context and context.may_start else lambda: True
        dispatching = False

        def begin_dispatch():
            nonlocal dispatching
            limiter.begin_dispatch(allowed)
            dispatching = True
            logger.info('WB stock dispatch method=%s context=%r monotonic_ns=%d',
                        request.method, context, time.monotonic_ns())

        def finish_dispatch():
            nonlocal dispatching
            if dispatching:
                limiter.finish_dispatch()
                dispatching = False

        def trace(event, info):
            if event.endswith('.send_request_headers.started'):
                begin_dispatch()
            elif event.endswith(('.send_request_headers.complete', '.send_request_headers.failed')):
                finish_dispatch()

        if self.has_socket_trace:
            request.extensions['trace'] = trace
        else:
            begin_dispatch()
        try:
            response = self.transport.handle_request(request)
            limiter.record_response(response.status_code, response.headers)
            return response
        finally:
            finish_dispatch()

    def close(self) -> None:
        self.transport.close()


class WBClient:
    def __init__(self, settings: Settings, transport: httpx.BaseTransport | None = None, timeout: float = 30,
                 *, stock_limiter: StockRateLimiter | None = None):
        self.content_url = settings.content_url.rstrip('/')
        self.marketplace_url = settings.marketplace_url.rstrip('/')
        self.round2_enabled = settings.round2_enabled
        self.warehouse_ids = set(ROUND2_WAREHOUSES.values()) if settings.round2_enabled else {WAREHOUSE_ID}
        self.stock_limiter = stock_limiter
        self.transport = LoggingTransport(settings.token, transport, stock_limiter)
        self.log_filter = MaskFilter(self.transport.mask)
        self.filtered_loggers = [logging.getLogger(name) for name in ('httpx', 'httpcore.connection', 'httpcore.http11', 'httpcore.http2', 'httpcore.proxy', 'httpcore.socks')]
        for log in self.filtered_loggers:
            log.addFilter(self.log_filter)
        self.client = httpx.Client(headers={'Authorization': settings.token}, transport=self.transport, timeout=timeout, follow_redirects=False)

    def close(self) -> None:
        try:
            self.client.close()
        finally:
            for log in self.filtered_loggers:
                log.removeFilter(self.log_filter)

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.close()

    def _request(self, method: str, url: str, body: dict | None, context: RequestContext | None, expected_status: int = 200,
                 *, stock_request: bool = False, private: bool = False, params=None):
        try:
            response = self.client.request(method, url, json=body, params=params, extensions={
                'wb_context': context, 'wb_stock_request': stock_request, 'wb_private_request': private,
            })
        except httpx.RequestError as error:
            raise type(error)(self.transport.mask(str(error)), request=error.request) from None
        if not response.is_success:
            raise httpx.HTTPStatusError(f'WB HTTP {response.status_code}', request=response.request, response=response) from None
        if response.status_code != expected_status:
            raise ProtocolError(f'Неожиданный статус WB: {response.status_code}')
        return response

    def catalog(self, context: RequestContext | None = None) -> dict[str, set[int]]:
        cursor = {'limit': CATALOG_PAGE_SIZE}
        seen = set()
        result: dict[str, set[int]] = {}
        while True:
            response = self._request('POST', self.content_url + '/content/v2/get/cards/list', {'settings': {'sort': {'ascending': True}, 'cursor': cursor, 'filter': {'withPhoto': -1}}}, context)
            try:
                data = response.json()
                cards, page = data['cards'], data['cursor']
                total = page['total']
                if not isinstance(cards, list) or type(total) is not int or not 0 <= total <= CATALOG_PAGE_SIZE or total != len(cards):
                    raise ValueError()
                for card in cards:
                    if not isinstance(card['sizes'], list):
                        raise ValueError()
                    for size in card['sizes']:
                        chrt_id, skus = size['chrtID'], size['skus']
                        if type(chrt_id) is not int or chrt_id <= 0 or not isinstance(skus, list) or any(not isinstance(sku, str) or not sku for sku in skus):
                            raise ValueError()
                        for sku in skus:
                            result.setdefault(sku, set()).add(chrt_id)
                if total < CATALOG_PAGE_SIZE:
                    return result
                next_cursor = (page['updatedAt'], page['nmID'])
                if not isinstance(next_cursor[0], str) or not next_cursor[0] or type(next_cursor[1]) is not int or next_cursor in seen:
                    raise ValueError()
                seen.add(next_cursor)
                cursor = {'limit': CATALOG_PAGE_SIZE, 'updatedAt': next_cursor[0], 'nmID': next_cursor[1]}
            except (KeyError, TypeError, ValueError) as error:
                raise ProtocolError('Некорректный ответ каталога WB') from error

    def _stocks_url(self, warehouse_id):
        if warehouse_id not in self.warehouse_ids:
            raise ValueError('Склад отсутствует в списке разрешённых')
        return self.marketplace_url + f'/api/v3/stocks/{warehouse_id}'

    def get_stocks(self, chrt_ids: list[int], context: RequestContext | None = None, *, warehouse_id=WAREHOUSE_ID) -> dict[int, int]:
        self._validate_ids(chrt_ids)
        response = self._request('POST', self._stocks_url(warehouse_id), {'chrtIds': chrt_ids},
                                 context, stock_request=True)
        try:
            entries = response.json()['stocks']
            if not isinstance(entries, list):
                raise ValueError()
            result = {}
            for entry in entries:
                chrt_id, amount = entry['chrtId'], entry['amount']
                if type(chrt_id) is not int or chrt_id not in chrt_ids or type(amount) is not int or amount < 0:
                    raise ValueError()
                if chrt_id in result and result[chrt_id] != amount:
                    raise ProtocolError(f'Противоречивые остатки WB для размера {chrt_id}')
                result[chrt_id] = amount
            return result
        except ProtocolError:
            raise
        except (KeyError, TypeError, ValueError) as error:
            raise ProtocolError('Некорректный ответ остатков WB') from error

    def put_stocks(self, stocks: dict[int, int], context: RequestContext | None = None, *, warehouse_id=WAREHOUSE_ID) -> None:
        self._validate_ids(list(stocks))
        if any(type(amount) is not int or amount < 0 for amount in stocks.values()):
            raise ValueError('Остатки должны быть неотрицательными целыми числами')
        self._request('PUT', self._stocks_url(warehouse_id),
                      {'stocks': [{'chrtId': key, 'amount': value} for key, value in stocks.items()]},
                      context, expected_status=204, stock_request=True)

    def fbs_request(self, method, path, body=None, *, status=200, params=None):
        if not self.round2_enabled:
            raise ValueError('Операции FBS доступны во втором раунде')
        response = self._request(method, self.marketplace_url + path, body, RequestContext('fbs'),
                                 expected_status=status, stock_request=True, private=True, params=params)
        return response.json() if status != 204 else None

    @staticmethod
    def _validate_ids(ids: list[int]) -> None:
        if not 1 <= len(ids) <= STOCK_BATCH_SIZE or any(type(value) is not int or not 0 < value < 2**64 for value in ids) or len(set(ids)) != len(ids):
            raise ValueError('Пакет должен содержать от 1 до 1000 различных идентификаторов размеров')
