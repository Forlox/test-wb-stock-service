import csv
import logging
import re
import stat
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

logger = logging.getLogger('uvicorn.error')


@dataclass(frozen=True)
class RowValue:
    line: int
    raw: str


@dataclass(frozen=True)
class RowError:
    barcode: str
    reason: str
    values: tuple[RowValue, ...]


@dataclass(frozen=True)
class FileCheck:
    reason: str | None
    modified_at: datetime | None
    detected_at: datetime
    age: timedelta | None


@dataclass(frozen=True)
class Intake:
    check: FileCheck
    stocks: dict[str, int]
    errors: tuple[RowError, ...]
    row_count: int = 0
    unique_count: int = 0


def notify_unavailable(check: FileCheck) -> None:
    # Подключить канал уведомлений оператора, когда он будет определён.
    pass


def check_file(path: Path, now: Callable[[], datetime], notify: Callable[[FileCheck], None] = notify_unavailable) -> FileCheck:
    detected = now()
    try:
        file_stat = path.stat()
        modified = datetime.fromtimestamp(file_stat.st_mtime, timezone.utc)
    except FileNotFoundError:
        result = FileCheck('missing', None, detected, None)
        notify(result)
        logger.warning('Выгрузка отклонена: %s', result.reason)
        return result
    except OSError:
        result = FileCheck('read_error', None, detected, None)
        logger.warning('Выгрузка отклонена: %s', result.reason)
        return result
    age = detected - modified
    if not stat.S_ISREG(file_stat.st_mode):
        result = FileCheck('read_error', modified, detected, age)
        logger.warning('Выгрузка отклонена: %s, возраст %s', result.reason, age)
        return result
    result = FileCheck('stale' if age > timedelta(hours=1) else None, modified, detected, age)
    if result.reason:
        notify(result)
        logger.warning('Выгрузка отклонена: %s, возраст %s', result.reason, age)
    return result


def read_stocks(path: Path, now: Callable[[], datetime], notify: Callable[[FileCheck], None] = notify_unavailable) -> Intake:
    check = check_file(path, now, notify)
    if check.reason:
        return Intake(check, {}, ())
    try:
        with path.open(encoding='utf-8', newline='') as stream:
            reader = csv.reader(stream, delimiter=';', strict=True)
            try:
                header = next(reader, None)
            except csv.Error:
                return rejected(check, 'invalid_header')
            if header is None:
                return rejected(check, 'empty')
            if header != ['баркод', 'остаток']:
                return rejected(check, 'invalid_header')
            rows = [(reader.line_num, row) for row in reader if row]
    except FileNotFoundError:
        missing = FileCheck('missing', None, check.detected_at, None)
        notify(missing)
        logger.warning('Выгрузка отклонена: missing')
        return Intake(missing, {}, ())
    except (OSError, UnicodeError, csv.Error):
        return rejected(check, 'read_error')
    if not rows:
        return rejected(check, 'empty')

    grouped: dict[str, list[tuple[RowValue, int | None]]] = defaultdict(list)
    errors = []
    for line, row in rows:
        barcode = row[0] if row else ''
        if len(row) != 2 or not barcode.strip():
            value = RowValue(line, ';'.join(row[1:]))
            errors.append(RowError(barcode, 'invalid_row', (value,)))
            if barcode.strip():
                grouped[barcode].append((value, None))
            continue
        value = RowValue(line, row[1])
        try:
            quantity = int(value.raw) if re.fullmatch(r'[0-9]+', value.raw) else None
        except ValueError:
            quantity = None
        if quantity is None:
            errors.append(RowError(barcode, 'invalid_quantity', (value,)))
        grouped[barcode].append((value, quantity))
    if not grouped:
        logger.warning('Выгрузка отклонена: empty, возраст %s, ошибок строк %d', check.age, len(errors))
        return Intake(FileCheck('empty', check.modified_at, check.detected_at, check.age), {}, tuple(errors), len(rows), 0)
    stocks = {}
    for barcode, values in grouped.items():
        quantities = {quantity for _, quantity in values if quantity is not None}
        if len(quantities) > 1:
            errors.append(RowError(barcode, 'conflicting_duplicates', tuple(value for value, quantity in values if quantity is not None)))
        if all(quantity is not None for _, quantity in values) and len(quantities) == 1:
            stocks[barcode] = quantities.pop()
    logger.info('Выгрузка принята: возраст %s, ошибок строк %d', check.age, len({value.line for error in errors for value in error.values}))
    return Intake(check, stocks, tuple(errors), len(rows), len(grouped))


def rejected(check: FileCheck, reason: str) -> Intake:
    logger.warning('Выгрузка отклонена: %s, возраст %s, ошибок строк 0', reason, check.age)
    return Intake(FileCheck(reason, check.modified_at, check.detected_at, check.age), {}, ())
