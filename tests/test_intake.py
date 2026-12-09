import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from app.intake import check_file, read_stocks

NOW = datetime(2026, 12, 9, tzinfo=timezone.utc)


def prepare(path, content, age=0):
    path.write_text(content, encoding='utf-8')
    stamp = (NOW - timedelta(seconds=age)).timestamp()
    os.utime(path, (stamp, stamp))
    return path


def read(path, notify=lambda check: None):
    return read_stocks(path, lambda: NOW, notify)


def test_original_sample(tmp_path):
    source = Path('docs/task/stocks.csv').read_text(encoding='utf-8')
    result = read(prepare(tmp_path / 'stocks.csv', source))
    assert (result.row_count, result.unique_count, len(result.stocks)) == (3038, 3035, 3029)
    assert sorted(error.values[0].line for error in result.errors if error.reason == 'invalid_quantity') == [369, 691, 1707, 1864, 1889]
    conflict, = [error for error in result.errors if error.reason == 'conflicting_duplicates']
    assert conflict.barcode == '2096409579917'
    assert [(v.line, v.raw) for v in conflict.values] == [(157, '162'), (1928, '122')]


def test_duplicates_zero_and_string_barcode(tmp_path):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n001;0\n001;0\n002;5\n002;5\n003;1\n003;2\n'))
    assert result.stocks == {'001': 0, '002': 5}
    assert result.errors[0].reason == 'conflicting_duplicates'


@pytest.mark.parametrize(('content', 'reason'), [('', 'empty'), ('баркод;остаток\n', 'empty'), ('wrong;header\n1;2\n', 'invalid_header')])
def test_rejected_format(tmp_path, content, reason):
    assert read(prepare(tmp_path / 'stocks.csv', content)).check.reason == reason


def test_freshness_and_notification(tmp_path):
    path = tmp_path / 'stocks.csv'
    notices = []
    assert read(path, notices.append).check.reason == 'missing'
    prepare(path, 'баркод;остаток\n1;0\n', 3600)
    assert check_file(path, lambda: NOW, notices.append).reason is None
    prepare(path, 'баркод;остаток\n1;0\n', 3601)
    assert read(path, notices.append).check.reason == 'stale'
    assert [notice.reason for notice in notices] == ['missing', 'stale']


def test_invalid_utf8_and_read_error(tmp_path, monkeypatch):
    path = prepare(tmp_path / 'stocks.csv', 'test')
    path.write_bytes(b'\xff')
    os.utime(path, (NOW.timestamp(), NOW.timestamp()))
    assert read(path).check.reason == 'read_error'
    def fail(*args, **kwargs):
        raise PermissionError()
    monkeypatch.setattr(Path, 'open', fail)
    assert read(path).check.reason == 'read_error'


def test_valid_prefix_is_accepted(tmp_path):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n001;3\n'))
    assert result.check.reason is None
    assert result.stocks == {'001': 3}


def test_blank_lines_are_empty(tmp_path):
    assert read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n\n')).check.reason == 'empty'


def test_oversized_quantity_does_not_stop_other_rows(tmp_path):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n1;' + '9' * 5000 + '\n2;4\n'))
    assert result.stocks == {'2': 4}
    assert result.errors[0].reason == 'invalid_quantity'
    assert len(result.errors[0].values[0].raw) == 5000


def test_directory_is_not_fresh_file(tmp_path):
    os.utime(tmp_path, (NOW.timestamp(), NOW.timestamp()))
    assert check_file(tmp_path, lambda: NOW).reason == 'read_error'


def test_malformed_duplicate_keeps_original_value(tmp_path):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\nA;1\nA;2\nA;3;garbage\n'))
    assert not result.stocks
    assert [(e.reason, [(v.line, v.raw) for v in e.values]) for e in result.errors] == [
        ('invalid_row', [(4, '3;garbage')]),
        ('conflicting_duplicates', [(2, '1'), (3, '2')]),
    ]


def test_malformed_header_is_format_error(tmp_path):
    assert read(prepare(tmp_path / 'stocks.csv', '"баркод;остаток')).check.reason == 'invalid_header'


def test_intake_logs_age_and_error_count(tmp_path, caplog):
    import logging
    with caplog.at_level(logging.INFO, logger='uvicorn.error'):
        read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\nA;1\nA;2\nA;3;garbage\n'))
    assert 'возраст 0:00:00, ошибок строк 3' in caplog.text


@pytest.mark.parametrize('row', [';', ';3', '  '])
def test_rows_without_barcode_rejected(tmp_path, row):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n' + row + '\n'))
    assert result.check.reason == 'empty'
    assert result.errors


def test_identified_invalid_row_is_not_empty_file(tmp_path):
    result = read(prepare(tmp_path / 'stocks.csv', 'баркод;остаток\n001;н/д\n'))
    assert result.check.reason is None
    assert result.errors[0].barcode == '001'
