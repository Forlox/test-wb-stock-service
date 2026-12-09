import json
import logging
from pathlib import Path

import httpx
import pytest

from app.config import Settings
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
