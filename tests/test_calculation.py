from datetime import datetime, timezone

import pytest

from app.calculation import StockHistory, calculate
from app.intake import FileCheck, Intake, RowError, RowValue
from app.storage import initialize_database


@pytest.fixture
def history(tmp_path):
    path = tmp_path / 'state.sqlite3'
    initialize_database(path)
    return StockHistory(path)


def intake(stocks, errors=(), reason=None):
    now = datetime.now(timezone.utc)
    return Intake(FileCheck(reason, now, now, None), stocks, tuple(errors))


def test_disappearance_failure_repeated_and_return(history):
    catalog = {'a': {1}, 'b': {2}}
    first = calculate(intake({'a': 8, 'b': 1}), catalog, history.known())
    history.save_attempt('first', first)
    history.confirm('first', {1, 2})
    for number in (1, 2):
        plan = calculate(intake({'b': 1}), catalog, history.known())
        assert plan.amounts == {1: 0, 2: 1}
        assert any(d.barcode == 'a' and 'исчезла' in d.reason for d in plan.diagnostics)
        history.save_attempt(f'failed-{number}', plan)
    history.confirm('failed-2', {1})
    returned = calculate(intake({'a': 6, 'b': 1}), catalog, history.known())
    assert returned.amounts == {1: 6, 2: 1}
    assert not any(d.barcode == 'a' and 'исчезла' in d.reason for d in returned.diagnostics)


def test_shared_size_missing_and_invalid(history):
    catalog = {'a': {1}, 'b': {1}}
    initial = calculate(intake({'a': 8, 'b': 5}), catalog, {})
    assert initial.amounts == {1: 13}
    history.save_attempt('one', initial)
    history.confirm('one', {1})
    missing = calculate(intake({'b': 5}), catalog, history.known())
    assert missing.amounts == {1: 5}
    invalid = RowError('a', 'invalid_quantity', (RowValue(3, 'н/д'),))
    result = calculate(intake({'b': 5}, [invalid]), catalog, history.known())
    assert result.amounts == {}
    assert result.diagnostics[0].rows[0].raw == 'н/д'


def test_conflicts_unknown_and_ambiguous_block_all_sizes(history):
    error = RowError('bad', 'conflicting_duplicates', (RowValue(2, '1'), RowValue(4, '2')))
    plan = calculate(intake({'ok': 4, 'unknown': 1, 'amb': 1, 'other': 3}, [error]), {'ok': {1}, 'bad': {1}, 'amb': {2, 3}, 'other': {2}}, {})
    assert plan.amounts == {}
    assert {d.reason for d in plan.diagnostics} == {'conflicting_duplicates', 'баркод не найден в WB', 'неоднозначный баркод в каталоге WB'}


def test_partial_confirmation_survives_restart(history):
    plan = calculate(intake({'a': 8, 'b': 3}), {'a': {1}, 'b': {2}}, {})
    history.save_attempt('run', plan)
    history.confirm('run', {1})
    reopened = StockHistory(history.path)
    assert reopened.known() == {'a': 1}
    assert reopened.pending('run') == {2: (3, {'b': 3})}
    reopened.confirm('run', {2})
    assert reopened.known() == {'a': 1, 'b': 2}


def test_rejected_input_and_atomic_confirmation(history):
    with pytest.raises(ValueError):
        calculate(intake({}, reason='stale'), {}, {})
    plan = calculate(intake({'a': 1}), {'a': {1}}, {})
    history.save_attempt('run', plan)
    with pytest.raises(ValueError):
        history.confirm('run', {1, 2})
    assert history.known() == {}
    assert 1 in history.pending('run')


def test_catalog_changes_do_not_update_unknown_previous_size(history):
    plan = calculate(intake({'b': 5}), {'a': {2, 3}, 'b': {1}}, {'a': 1})
    assert plan.amounts == {}
    assert any(d.barcode == 'a' and 'неоднозначный' in d.reason for d in plan.diagnostics)


def test_returned_barcode_updates_changed_mapping(history):
    first = calculate(intake({'a': 8}), {'a': {1}}, {})
    history.save_attempt('first', first)
    history.confirm('first', {1})
    plan = calculate(intake({'a': 6, 'b': 5, 'c': 4}), {'a': {2}, 'b': {2}, 'c': {1}}, history.known())
    assert plan.amounts == {1: 4, 2: 11}
    history.save_attempt('changed', plan)
    history.confirm('changed', {2})
    assert history.known()['a'] == 2


def test_missing_history_warning_survives_catalog_loss():
    result = calculate(intake({'b': 1}), {'b': {2}}, {'a': 1})
    assert result.amounts == {2: 1}
    assert any(d.barcode == 'a' and 'исчезла' in d.reason and d.sizes == (1,) for d in result.diagnostics)
    assert any(d.barcode == 'a' and 'не найден' in d.reason and d.sizes == (1,) for d in result.diagnostics)


def test_invalid_row_identifies_blocked_size():
    error = RowError('a', 'invalid_quantity', (RowValue(2, 'н/д'),))
    result = calculate(intake({'b': 5}, [error]), {'a': {1}, 'b': {1}}, {})
    assert result.amounts == {}
    assert result.diagnostics[0].sizes == (1,)
