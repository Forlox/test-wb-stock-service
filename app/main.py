from contextlib import asynccontextmanager
import logging

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from app.config import ConfigurationError, load_settings
from app.storage import initialize_database

logger = logging.getLogger('uvicorn.error')


@asynccontextmanager
async def lifespan(app: FastAPI):
    logger.info('Запуск сервиса')
    try:
        settings = load_settings()
    except ConfigurationError as exc:
        logger.error('Ошибка настроек: %s', exc)
        raise
    initialize_database(settings.database_path)
    yield
    logger.info('Остановка сервиса')


app = FastAPI(lifespan=lifespan)


@app.get('/', response_class=HTMLResponse)
def status():
    return '<html lang="ru"><head><meta charset="utf-8"><title>Статус остатков</title></head><body><h1>Статус остатков</h1><p>Синхронизация пока не реализована.</p></body></html>'
