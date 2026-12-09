import csv
import logging
import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable

logger = logging.getLogger(__name__)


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
        modified = datetime.fromtimestamp(path.stat().st_mtime, timezone.utc)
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
            header = next(reader, None)
            if header is None:
                return rejected(check, 'empty')
            if header != ['баркод', 'остаток']:
                return rejected(check, 'invalid_header')
            rows = [(reader.line_num, row) for row in reader]
    except FileNotFoundError:
        missing = FileCheck('missing', None, check.detected_at, None)
        notify(missing)
        logger.warning('Выгрузка отклонена: missing')
        return Intake(missing, {}, ())
    except (OSError, UnicodeError, csv.Error):
        return rejected(check, 'read_error')
    if not rows:
        return rejected(check, 'empty')

    grouped: dict[str, list[RowValue]] = defaultdict(list)
    errors = []
    for line, row in rows:
        barcode = row[0] if row else ''
        if len(row) != 2 or not barcode:
            errors.append(RowError(barcode, 'invalid_row', (RowValue(line, ';'.join(row)),)))
            if barcode:
                grouped[barcode].append(RowValue(line, ''))
            continue
        grouped[barcode].append(RowValue(line, row[1]))
    stocks = {}
    for barcode, values in grouped.items():
        invalid = [value for value in values if not re.fullmatch(r'[0-9]+', value.raw)]
        if invalid:
            errors.extend(RowError(barcode, 'invalid_quantity', (value,)) for value in invalid)
        quantities = {int(value.raw) for value in values if re.fullmatch(r'[0-9]+', value.raw)}
        if len(quantities) > 1:
            errors.append(RowError(barcode, 'conflicting_duplicates', tuple(values)))
        if not invalid and len(quantities) == 1:
            stocks[barcode] = quantities.pop()
    logger.info('Выгрузка принята: возраст %s, ошибок строк %d', check.age, len(errors))
    return Intake(check, stocks, tuple(errors), len(rows), len(grouped))


def rejected(check: FileCheck, reason: str) -> Intake:
    logger.warning('Выгрузка отклонена: %s, возраст %s, ошибок строк 0', reason, check.age)
    return Intake(FileCheck(reason, check.modified_at, check.detected_at, check.age), {}, ())
