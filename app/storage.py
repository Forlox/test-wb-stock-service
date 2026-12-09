import logging
import sqlite3
from pathlib import Path

logger = logging.getLogger('uvicorn.error')


def initialize_database(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        version = connection.execute('PRAGMA user_version').fetchone()[0]
        if version > 4:
            raise RuntimeError('Неподдерживаемая версия базы данных')
        if version < 2:
            connection.execute('BEGIN IMMEDIATE')
            connection.execute('CREATE TABLE IF NOT EXISTS synced_barcodes (barcode TEXT PRIMARY KEY, size_id TEXT NOT NULL)')
            connection.execute('CREATE TABLE IF NOT EXISTS stock_attempts (attempt_id TEXT NOT NULL, size_id TEXT NOT NULL, amount TEXT NOT NULL, contributions TEXT NOT NULL, confirmed INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (attempt_id, size_id))')
            connection.execute('PRAGMA user_version = 2')
        if version < 3:
            connection.execute('CREATE TABLE IF NOT EXISTS delivery_batches (batch_id TEXT PRIMARY KEY, generation TEXT NOT NULL, amounts TEXT NOT NULL, state TEXT NOT NULL, checked_at TEXT, observed TEXT)')
            connection.execute('PRAGMA user_version = 3')
        if version < 4:
            connection.execute('CREATE TABLE IF NOT EXISTS delivery_sources (source_id TEXT PRIMARY KEY, digest TEXT NOT NULL)')
            connection.execute('PRAGMA user_version = 4')
    logger.info('База данных открыта')
