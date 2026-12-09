import json
import logging
import sqlite3
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from app.intake import Intake, RowError

logger = logging.getLogger('uvicorn.error')


@dataclass(frozen=True)
class Diagnostic:
    barcode: str
    reason: str
    rows: tuple = ()
    sizes: tuple[int, ...] = ()


@dataclass(frozen=True)
class Calculation:
    amounts: dict[int, int]
    contributions: dict[int, dict[str, int | None]]
    diagnostics: tuple[Diagnostic, ...]


def calculate(intake: Intake, catalog: dict[str, set[int]], history: dict[str, int]) -> Calculation:
    if intake.check.reason is not None:
        raise ValueError('Отклонённая выгрузка не может использоваться для расчёта')
    diagnostics = [Diagnostic(e.barcode, e.reason, e.values, tuple(sorted(set(catalog.get(e.barcode, set())) | ({history[e.barcode]} if e.barcode in history else set())))) for e in intake.errors]
    invalid = {e.barcode for e in intake.errors if e.barcode.strip()}
    present = set(intake.stocks) | invalid
    blocked = set()
    contributions = defaultdict(dict)
    for barcode in sorted(present | set(history)):
        sizes = set(catalog.get(barcode, set()))
        previous = history.get(barcode)
        if barcode not in present and previous is not None:
            diagnostics.append(Diagnostic(barcode, 'Строка исчезла из свежей выгрузки, остаток баркода принят за 0', sizes=(previous,)))
        if len(sizes) != 1:
            if previous is not None:
                blocked.add(previous)
            blocked.update(sizes)
            reason = 'баркод не найден в WB' if not sizes else 'неоднозначный баркод в каталоге WB'
            diagnostics.append(Diagnostic(barcode, reason, sizes=tuple(sorted(sizes | ({previous} if previous is not None else set())))))
            continue
        size = next(iter(sizes))
        if previous is not None and previous != size and barcode not in intake.stocks:
            blocked.update((previous, size))
            diagnostics.append(Diagnostic(barcode, 'изменилось соответствие размера WB', sizes=(previous, size)))
            continue
        if barcode in invalid:
            blocked.add(size)
        elif barcode in intake.stocks:
            contributions[size][barcode] = intake.stocks[barcode]
        else:
            contributions[size][barcode] = None
    amounts = {size: sum(value for value in barcodes.values() if value is not None) for size, barcodes in contributions.items() if size not in blocked}
    included = {size: contributions[size] for size in amounts}
    logger.info('Расчёт: размеров %d, пропущено размеров %d, диагностик %d', len(amounts), len(blocked), len(diagnostics))
    for diagnostic in diagnostics:
        logger.info('Диагностика: баркод %s, причина %s, строки %s, размеры %s', diagnostic.barcode, diagnostic.reason, diagnostic.rows, diagnostic.sizes)
    return Calculation(amounts, included, tuple(diagnostics))


class StockHistory:
    def __init__(self, path: Path):
        self.path = path

    def known(self) -> dict[str, int]:
        with sqlite3.connect(self.path) as connection:
            return {barcode: int(size) for barcode, size in connection.execute('SELECT barcode, size_id FROM synced_barcodes')}

    def save_attempt(self, attempt_id: str, plan: Calculation) -> None:
        if not attempt_id or not plan.amounts:
            raise ValueError('Попытка должна иметь идентификатор и размеры')
        if set(plan.amounts) != set(plan.contributions):
            raise ValueError('Состав попытки не совпадает с размерами')
        with sqlite3.connect(self.path) as connection:
            for size, amount in plan.amounts.items():
                values = plan.contributions[size]
                if not values or sum(value for value in values.values() if value is not None) != amount:
                    raise ValueError('Некорректный состав попытки')
                connection.execute('INSERT INTO stock_attempts (attempt_id, size_id, amount, contributions) VALUES (?, ?, ?, ?)', (attempt_id, str(size), str(amount), json.dumps(values, ensure_ascii=False)))
        logger.info('Сохранена попытка %s: размеров %d', attempt_id, len(plan.amounts))

    def pending(self, attempt_id: str) -> dict[int, tuple[int, dict[str, int | None]]]:
        with sqlite3.connect(self.path) as connection:
            return {int(size): (int(amount), json.loads(values)) for size, amount, values in connection.execute('SELECT size_id, amount, contributions FROM stock_attempts WHERE attempt_id = ? AND confirmed = 0', (attempt_id,))}

    def confirm(self, attempt_id: str, sizes: set[int], *, overwrite: bool = True) -> None:
        with sqlite3.connect(self.path) as connection:
            for size in sizes:
                row = connection.execute('SELECT contributions FROM stock_attempts WHERE attempt_id = ? AND size_id = ? AND confirmed = 0', (attempt_id, str(size))).fetchone()
                if row is None:
                    raise ValueError('Не найдена неподтверждённая попытка размера')
                for barcode, amount in json.loads(row[0]).items():
                    if amount is not None:
                        if overwrite:
                            connection.execute('INSERT INTO synced_barcodes (barcode, size_id) VALUES (?, ?) ON CONFLICT(barcode) DO UPDATE SET size_id = excluded.size_id', (barcode, str(size)))
                        else:
                            connection.execute('INSERT OR IGNORE INTO synced_barcodes (barcode, size_id) VALUES (?, ?)', (barcode, str(size)))
                connection.execute('UPDATE stock_attempts SET confirmed = 1 WHERE attempt_id = ? AND size_id = ?', (attempt_id, str(size)))
        logger.info('Подтверждена попытка %s: размеров %d', attempt_id, len(sizes))
