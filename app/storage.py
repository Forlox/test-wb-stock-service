import logging
import sqlite3
from pathlib import Path

logger = logging.getLogger('uvicorn.error')


def initialize_database(path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(path) as connection:
        version = connection.execute('PRAGMA user_version').fetchone()[0]
        if version > 1:
            raise RuntimeError('Неподдерживаемая версия базы данных')
        if version == 0:
            connection.execute('PRAGMA user_version = 1')
    logger.info('База данных открыта')
