from contextlib import asynccontextmanager
import asyncio
import html
import logging
from datetime import datetime, timezone

from fastapi import FastAPI
from fastapi.responses import HTMLResponse

from app.config import ConfigurationError, load_settings
from app.storage import initialize_database
from app.runtime import Runtime, read_status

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
    runtime = Runtime(settings)
    app.state.settings = settings
    task = asyncio.create_task(runtime.run())
    app.state.runtime_task = task
    await asyncio.sleep(0)
    if task.done():
        await task
    try:
        yield
    finally:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
    logger.info('Остановка сервиса')


app = FastAPI(lifespan=lifespan, openapi_url=None, docs_url=None, redoc_url=None)


@app.get('/', response_class=HTMLResponse)
def status():
    if app.state.runtime_task.done():
        return HTMLResponse('<html lang="ru"><body>Синхронизация остановлена из-за ошибки.</body></html>', status_code=503)
    data = read_status(app.state.settings.database_path)
    reasons = {'missing': 'Файл отсутствует; обновление приостановлено',
               'stale': 'Файл старше часа; обновление приостановлено',
               'empty': 'В файле нет строк данных', 'invalid_header': 'Некорректный заголовок файла',
               'read_error': 'Ошибка чтения файла'}
    data['waiting'] = reasons.get(data.get('waiting'), data.get('waiting'))
    fields = [('Время файла', 'file_time'), ('Обнаружение', 'detected_at'),
              ('Последний проход', 'last_pass'), ('Последняя отправка WB', 'last_response'),
              ('Последнее контрольное чтение', 'last_checked'), ('Обновлено', 'updated'),
              ('Пропущено', 'skipped'), ('Ожидает', 'pending'), ('Причина ожидания', 'waiting')]
    fields.append(('Ошибка отправки', 'delivery_error'))
    rows = ''.join(f'<li>{html.escape(label)}: {html.escape(str(data.get(key) if data.get(key) is not None else "—"))}</li>' for label, key in fields)
    diagnostics = ''.join(f'<li>{html.escape(str(item))}</li>' for item in data.get('diagnostics', []))
    detected = data.get('detected_at')
    end = datetime.now(timezone.utc)
    if not data.get('pending') and not data.get('waiting') and data.get('last_response'):
        end = datetime.fromisoformat(data['last_response'])
    delay = max(0, int((end - datetime.fromisoformat(detected)).total_seconds())) if detected else None
    delay_text = str(delay) if delay is not None else '—'
    return f'<html lang="ru"><head><meta charset="utf-8"><title>Статус остатков</title></head><body><h1>Статус остатков</h1><ul>{rows}<li>Задержка с обнаружения, с: {delay_text}</li></ul><h2>Диагностика</h2><ul>{diagnostics}</ul></body></html>'
