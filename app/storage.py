import logging
import sqlite3
from dataclasses import dataclass
from pathlib import Path

logger = logging.getLogger('uvicorn.error')

@dataclass(frozen=True)
class StockTables:
    barcodes: str
    attempts: str
    batches: str
    sources: str


MAIN_STOCK_TABLES = StockTables('synced_barcodes', 'stock_attempts', 'delivery_batches', 'delivery_sources')
MYTISHCHI_STOCK_TABLES = StockTables(
    'mytishchi_synced_barcodes', 'mytishchi_stock_attempts', 'mytishchi_delivery_batches', 'mytishchi_delivery_sources',
)

_STOCK_SCHEMA = (
    '''CREATE TABLE IF NOT EXISTS {barcodes} (barcode TEXT PRIMARY KEY, size_id TEXT NOT NULL)''',
    '''CREATE TABLE IF NOT EXISTS {attempts} (
        attempt_id TEXT NOT NULL, size_id TEXT NOT NULL, amount TEXT NOT NULL, contributions TEXT NOT NULL,
        confirmed INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (attempt_id, size_id)
    )''',
    '''CREATE TABLE IF NOT EXISTS {batches} (
        batch_id TEXT PRIMARY KEY, generation TEXT NOT NULL, amounts TEXT NOT NULL,
        state TEXT NOT NULL, checked_at TEXT, observed TEXT
    )''',
    '''CREATE TABLE IF NOT EXISTS {sources} (source_id TEXT PRIMARY KEY, digest TEXT NOT NULL)''',
)


def _create_stock_tables(connection, tables, statements):
    for sql in statements:
        connection.execute(sql.format(barcodes=tables.barcodes, attempts=tables.attempts,
                                      batches=tables.batches, sources=tables.sources))


def initialize_database(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        version = connection.execute('PRAGMA user_version').fetchone()[0]
        if version > 4:
            raise RuntimeError('Неподдерживаемая версия базы данных')
        if version < 2:
            connection.execute('BEGIN IMMEDIATE')
            _create_stock_tables(connection, MAIN_STOCK_TABLES, _STOCK_SCHEMA[:2])
            connection.execute('PRAGMA user_version = 2')
        if version < 3:
            _create_stock_tables(connection, MAIN_STOCK_TABLES, _STOCK_SCHEMA[2:3])
            connection.execute('PRAGMA user_version = 3')
        if version < 4:
            _create_stock_tables(connection, MAIN_STOCK_TABLES, _STOCK_SCHEMA[3:])
            connection.execute('PRAGMA user_version = 4')
    logger.info('База данных открыта')


def initialize_mytishchi_storage(path: Path) -> None:
    with sqlite3.connect(path) as connection:
        connection.execute('BEGIN IMMEDIATE')
        _create_stock_tables(connection, MYTISHCHI_STOCK_TABLES, _STOCK_SCHEMA)
