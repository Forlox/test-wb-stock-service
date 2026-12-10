import json
import logging
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event

import httpx
import pytest

from app.config import Settings
from app.rate_limit import StockRateLimiter
from app.wb_client import ProtocolError, RequestContext, WBClient


@pytest.fixture
def settings():
    return Settings('https://content.example', 'https://market.example', 'https://common.example', 'secret-test-marker', Path('exchange'), Path('db'))


def test_catalog_pagination_and_ambiguous_barcode(settings):
    requests = []
    def respond(request):
        requests.append(request)
        cursor = json.loads(request.content)['settings']['cursor']
        if 'nmID' not in cursor:
            cards = [{'sizes': [{'chrtID': n, 'skus': ['same' if n == 1 else str(n)]}]} for n in range(1, 101)]
            return httpx.Response(200, json={'cards': cards, 'cursor': {'total': 100, 'updatedAt': '2026-01-01', 'nmID': 100}})
        assert cursor == {'limit': 100, 'updatedAt': '2026-01-01', 'nmID': 100}
        return httpx.Response(200, json={'cards': [{'sizes': [{'chrtID': 101, 'skus': ['same']}]}], 'cursor': {'total': 1}})
    with WBClient(settings, httpx.MockTransport(respond)) as client:
        assert client.catalog()['same'] == {1, 101}
    assert all(r.url.host == 'content.example' and r.method == 'POST' for r in requests)
    assert requests[0].headers['Authorization'] == settings.token


def test_catalog_failure_does_not_return_partial_result(settings):
    count = 0
    def respond(request):
        nonlocal count
        count += 1
        if count == 1:
            return httpx.Response(200, json={'cards': [{'sizes': []}] * 100, 'cursor': {'total': 100, 'updatedAt': 'date', 'nmID': 1}})
        return httpx.Response(500, text='server failure')
    with WBClient(settings, httpx.MockTransport(respond)) as client:
        with pytest.raises(httpx.HTTPStatusError):
            client.catalog()


def test_stock_read_write_and_limits(settings):
    requests = []
    def respond(request):
        requests.append(request)
        if request.method == 'POST':
            return httpx.Response(200, json={'stocks': [{'chrtId': 12, 'amount': 0}]})
        return httpx.Response(204)
    with WBClient(settings, httpx.MockTransport(respond)) as client:
        assert client.get_stocks([12, 13]) == {12: 0}
        client.put_stocks({12: 0, 13: 5})
        with pytest.raises(ValueError):
            client.get_stocks(list(range(1, 1002)))
        with pytest.raises(ValueError):
            client.put_stocks({12: -1})
    assert all(r.url.host == 'market.example' and r.url.path == '/api/v3/stocks/176488' for r in requests)
    assert json.loads(requests[1].content) == {'stocks': [{'chrtId': 12, 'amount': 0}, {'chrtId': 13, 'amount': 5}]}


def test_round2_routes_are_enabled_explicitly_and_fbs_logs_exclude_codes(settings, caplog):
    requests = []
    code = '010000000000000121mock-serial\x1d93abcd'

    def respond(request):
        requests.append(request)
        if request.method == 'GET':
            return httpx.Response(200, json={'orders': [{'private': code}]})
        return httpx.Response(204)

    transport = httpx.MockTransport(respond)
    with WBClient(settings, transport) as client:
        with pytest.raises(ValueError):
            client.put_stocks({12: 5}, warehouse_id=454567)
        with pytest.raises(ValueError):
            client.fbs_request('GET', '/api/v3/orders/new')

    with caplog.at_level(logging.INFO):
        limiter = StockRateLimiter(0.01)
        with WBClient(replace(settings, round2_enabled=True), transport, stock_limiter=limiter) as client:
            with pytest.raises(ValueError):
                client.put_stocks({12: 5}, warehouse_id=999)
            client.put_stocks({12: 5}, warehouse_id=454567)
            client.fbs_request('GET', '/api/v3/orders/new')
            client.fbs_request('PUT', '/api/v3/orders/42/meta/sgtin', {'sgtins': [code]}, status=204)
    assert [r.url.path for r in requests] == [
        '/api/v3/stocks/454567', '/api/v3/orders/new', '/api/v3/orders/42/meta/sgtin',
    ]
    assert all(r.extensions['wb_stock_request'] for r in requests)
    assert json.loads(requests[2].content) == {'sgtins': [code]}
    assert 'mock-serial' not in caplog.text


def test_stock_transport_spaces_header_sends_after_connection_delays(settings):
    put_connecting = Event()
    post_writing_headers = Event()
    put_ready = Event()
    starts = []

    class TracedTransport(httpx.HTTPTransport):
        def handle_request(self, request):
            trace = request.extensions['trace']
            if request.method == 'PUT':
                put_connecting.set()
                assert put_ready.wait(2)
            trace('http11.send_request_headers.started', {})
            starts.append((request.method, time.monotonic_ns()))
            if request.method == 'POST':
                post_writing_headers.set()
                time.sleep(0.02)
            trace('http11.send_request_headers.complete', {})
            if request.method == 'POST':
                return httpx.Response(200, json={'stocks': []})
            return httpx.Response(204)

    with WBClient(settings, TracedTransport(), stock_limiter=StockRateLimiter(0.03)) as client:
        with ThreadPoolExecutor(max_workers=2) as executor:
            write = executor.submit(client.put_stocks, {12: 0})
            assert put_connecting.wait(2)
            read = executor.submit(client.get_stocks, [12])
            assert post_writing_headers.wait(2)
            put_ready.set()
            write.result(2)
            read.result(2)
    assert [method for method, _ in starts] == ['POST', 'PUT']
    assert starts[1][1] - starts[0][1] >= 30_000_000


def test_stock_transport_applies_429_to_next_write(settings):
    starts = []

    def respond(request):
        starts.append(time.monotonic_ns())
        if request.method == 'POST':
            return httpx.Response(429, headers={'X-Ratelimit-Retry': '0.04'})
        return httpx.Response(204)

    with WBClient(settings, httpx.MockTransport(respond), stock_limiter=StockRateLimiter(0.001)) as client:
        with pytest.raises(httpx.HTTPStatusError):
            client.get_stocks([12])
        client.put_stocks({12: 0})
    assert starts[1] - starts[0] >= 40_000_000


def test_stock_read_accepts_matching_duplicates_and_rejects_conflicts(settings):
    amounts = iter((0, 7))

    def respond(request):
        return httpx.Response(200, json={'stocks': [
            {'chrtId': 12, 'amount': 0}, {'chrtId': 12, 'amount': next(amounts)},
        ]})

    with WBClient(settings, httpx.MockTransport(respond)) as client:
        assert client.get_stocks([12]) == {12: 0}
        with pytest.raises(ProtocolError, match='Противоречивые остатки WB для размера 12'):
            client.get_stocks([12])


def test_logging_masks_token_on_error_and_timeout(settings, caplog):
    def respond(request):
        if request.method == 'POST':
            return httpx.Response(429, headers={'X-Ratelimit-Retry': '3', 'X-Debug': settings.token}, text='failure ' + settings.token)
        raise httpx.ReadTimeout('timeout ' + settings.token, request=request)
    with caplog.at_level(logging.INFO, logger='uvicorn.error'):
        with WBClient(settings, httpx.MockTransport(respond)) as client:
            with pytest.raises(httpx.HTTPStatusError) as error:
                client.get_stocks([1], RequestContext('run', 'batch', 2))
            assert error.value.response.headers['X-Ratelimit-Retry'] == '3'
            with pytest.raises(httpx.ReadTimeout):
                client.put_stocks({1: 0})
    assert settings.token not in caplog.text
    for expected in ('[MASKED]', '429', 'failure', 'ReadTimeout', 'absent', 'batch', 'x-ratelimit-retry'):
        assert expected in caplog.text


def test_bad_catalog_and_stock_response_fail_closed(settings):
    with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(200, json={'cards': [], 'cursor': {'total': 1}}))) as client:
        with pytest.raises(ProtocolError):
            client.catalog()
    with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(200, json={'stocks': [{'chrtId': 2, 'amount': 0}]}))) as client:
        with pytest.raises(ProtocolError):
            client.get_stocks([1])


def test_httpx_log_and_exception_do_not_reveal_token(settings, caplog):
    from dataclasses import replace
    settings = replace(settings, marketplace_url='https://market.example/' + settings.token)
    def respond(request):
        return httpx.Response(429, headers={'location': 'https://market.example/' + settings.token})
    with caplog.at_level(logging.INFO):
        with WBClient(settings, httpx.MockTransport(respond)) as client:
            with pytest.raises(httpx.HTTPStatusError) as error:
                client.get_stocks([1])
            logging.getLogger('test').exception('failure', exc_info=error.value)
    assert settings.token not in caplog.text


def test_invalid_sizes_fail_closed(settings):
    for sizes in ({}, ''):
        body = {'cards': [{'sizes': sizes}], 'cursor': {'total': 1}}
        with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(200, json=body))) as client:
            with pytest.raises(ProtocolError):
                client.catalog()


def test_body_decode_error_logs_received_status(settings, caplog):
    with caplog.at_level(logging.INFO):
        with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(503, headers={'Content-Encoding': 'gzip'}, stream=httpx.ByteStream(b'broken')))) as client:
            with pytest.raises(httpx.DecodingError):
                client.get_stocks([1])
    assert 'status=503' in caplog.text
    assert 'body_read_error=DecodingError' in caplog.text


def test_debug_httpcore_mask_and_filter_cleanup(settings, caplog):
    core = logging.getLogger('httpcore.http11')
    before = len(core.filters)
    with caplog.at_level(logging.DEBUG):
        with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(204))):
            core.debug('header %r', settings.token)
            assert len(core.filters) == before + 1
    assert settings.token not in caplog.text
    assert '[MASKED]' in caplog.text
    assert len(core.filters) == before


def test_unexpected_success_status_is_not_complete_catalog(settings):
    with WBClient(settings, httpx.MockTransport(lambda request: httpx.Response(206, json={'cards': [], 'cursor': {'total': 0}}))) as client:
        with pytest.raises(ProtocolError):
            client.catalog()
