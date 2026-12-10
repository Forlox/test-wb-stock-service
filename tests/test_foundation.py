import base64
import sqlite3

import pytest
from fastapi.testclient import TestClient

from app.config import ConfigurationError, load_settings
from app.main import app
from app.storage import initialize_database


@pytest.fixture
def settings_env(monkeypatch, tmp_path):
    values = {
        'WB_CONTENT_API_URL': 'https://content.example',
        'WB_MARKETPLACE_API_URL': 'https://marketplace.example',
        'WB_COMMON_API_URL': 'https://common.example',
        'WB_API_TOKEN': 'secret-test-marker',
        'STOCKS_DIR': str(tmp_path),
        'DATABASE_PATH': str(tmp_path / 'state.sqlite3'),
    }
    for key, value in values.items():
        monkeypatch.setenv(key, value)
    return values


def test_settings_and_secret_repr(settings_env, tmp_path):
    settings = load_settings(tmp_path / 'missing.env')
    assert settings.token == settings_env['WB_API_TOKEN']
    assert 'secret-test-marker' not in repr(settings)


def test_round2_codes_decode_without_exposing_values(settings_env, monkeypatch, tmp_path):
    from app.fbs import parse_codes

    monkeypatch.setenv('WB_ROUND2_ENABLED', '1')
    monkeypatch.setenv('WB_MARKETPLACE_API_URL', 'https://marketplace-api.essentq.ru')
    monkeypatch.setenv('WB_ROUND2_STOCKS_SHA256', 'a' * 64)
    code = '010123456789012321synthetic\x1d93checksum'
    encoded = base64.b64encode(('\ufeff' + code + '\r\n').encode()).decode()
    monkeypatch.setenv('WB_ROUND2_MARKING_CODES_B64', encoded)
    settings = load_settings(tmp_path / 'missing.env')
    assert list(parse_codes(settings.round2_marking_codes).values())[0].value == code
    assert code not in repr(settings) and encoded not in repr(settings)
    for invalid in ('', 'invalid!synthetic', base64.b64encode(b'\xff').decode()):
        monkeypatch.setenv('WB_ROUND2_MARKING_CODES_B64', invalid)
        with pytest.raises(ConfigurationError) as error:
            load_settings(tmp_path / 'missing.env')
        assert invalid not in str(error.value) if invalid else True


def test_missing_setting(settings_env, monkeypatch, tmp_path):
    monkeypatch.delenv('WB_API_TOKEN')
    with pytest.raises(ConfigurationError, match='WB_API_TOKEN'):
        load_settings(tmp_path / 'missing.env')


def test_invalid_url_does_not_expose_secret(settings_env, monkeypatch, tmp_path):
    monkeypatch.setenv('WB_CONTENT_API_URL', 'https://secret-test-marker:invalid@example.com')
    with pytest.raises(ConfigurationError) as error:
        load_settings(tmp_path / 'missing.env')
    assert 'secret-test-marker' not in str(error.value)


def test_database_initialization_is_idempotent(tmp_path):
    database = tmp_path / 'db' / 'state.sqlite3'
    initialize_database(database)
    initialize_database(database)
    with sqlite3.connect(database) as connection:
        assert connection.execute('PRAGMA user_version').fetchone()[0] == 4


def test_status(settings_env):
    with TestClient(app) as client:
        response = client.get('/')
    assert response.status_code == 200
    assert 'Статус остатков' in response.text


def test_status_reports_stopped_runtime(settings_env):
    with TestClient(app) as client:
        client.portal.call(app.state.runtime_task.cancel)
        response = client.get('/')
    assert response.status_code == 503


def test_malformed_dotenv_missing_value_is_safe(monkeypatch, tmp_path):
    for key in ('WB_CONTENT_API_URL', 'WB_MARKETPLACE_API_URL', 'WB_COMMON_API_URL', 'WB_API_TOKEN', 'STOCKS_DIR'):
        monkeypatch.delenv(key, raising=False)
    env = tmp_path / '.env'
    env.write_text('WB_CONTENT_API_URL=https://content.example\nWB_MARKETPLACE_API_URL=https://market.example\nWB_COMMON_API_URL=https://common.example\nWB_API_TOKEN\nSTOCKS_DIR=exchange\n', encoding='utf-8')
    with pytest.raises(ConfigurationError, match='WB_API_TOKEN'):
        load_settings(env)


def test_lifecycle_logs(settings_env, caplog):
    import logging
    with caplog.at_level(logging.INFO, logger='uvicorn.error'):
        with TestClient(app):
            pass
    for event in ('Запуск сервиса', 'База данных открыта', 'Остановка сервиса'):
        assert event in caplog.text


def test_url_with_whitespace_is_rejected(settings_env, monkeypatch, tmp_path):
    monkeypatch.setenv('WB_CONTENT_API_URL', 'https://bad host.example')
    with pytest.raises(ConfigurationError, match='WB_CONTENT_API_URL'):
        load_settings(tmp_path / 'missing.env')


def test_unencrypted_api_url_is_rejected(settings_env, monkeypatch, tmp_path):
    monkeypatch.setenv('WB_MARKETPLACE_API_URL', 'http://market.example')
    with pytest.raises(ConfigurationError, match='WB_MARKETPLACE_API_URL'):
        load_settings(tmp_path / 'missing.env')


def test_database_migrates_existing_version(tmp_path):
    database = tmp_path / 'state.sqlite3'
    with sqlite3.connect(database) as connection:
        connection.execute('PRAGMA user_version = 1')
    initialize_database(database)
    with sqlite3.connect(database) as connection:
        assert connection.execute('PRAGMA user_version').fetchone()[0] == 4
        assert connection.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name IN ('synced_barcodes', 'stock_attempts')").fetchone()[0] == 2


@pytest.mark.parametrize('name', ['WB_STOCK_REQUEST_INTERVAL_SECONDS', 'WB_STOCK_429_FALLBACK_SECONDS'])
@pytest.mark.parametrize('value', ['', '0', '-1', 'nan', 'inf', 'bad'])
def test_invalid_stock_rate_settings(settings_env, monkeypatch, tmp_path, name, value):
    monkeypatch.setenv(name, value)
    with pytest.raises(ConfigurationError, match=name):
        load_settings(tmp_path / 'missing.env')


def test_stock_rate_settings_are_connected(settings_env, monkeypatch, tmp_path):
    from app.runtime import Runtime
    monkeypatch.setenv('WB_STOCK_REQUEST_INTERVAL_SECONDS', '0.13')
    monkeypatch.setenv('WB_STOCK_429_FALLBACK_SECONDS', '0.42')
    settings = load_settings(tmp_path / 'missing.env')
    runtime = Runtime(settings)
    try:
        assert runtime.delivery.limiter.interval == 0.13
        assert runtime.delivery.limiter.fallback == 0.42
    finally:
        runtime.client.close()
