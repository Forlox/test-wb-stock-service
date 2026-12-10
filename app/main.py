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

WAITING_REASONS = {
    'missing': 'Файл отсутствует, обновление приостановлено',
    'stale': 'Файл старше часа, обновление приостановлено',
    'empty': 'В файле нет строк данных',
    'invalid_header': 'Некорректный заголовок файла',
    'read_error': 'Ошибка чтения файла',
    'snapshot_mismatch': 'SHA-256 файла отличается от согласованной выгрузки',
    'invalid_warehouse': 'В выгрузке указан неизвестный склад',
    'missing_warehouse': 'В выгрузке отсутствуют строки одного из складов',
}
STOCK_COUNTS = [('Обновлено', 'updated'), ('Пропущено', 'skipped'), ('Ожидает', 'pending'),
                ('Причина ожидания', 'waiting'), ('Ошибка отправки', 'delivery_error')]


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


def rendered(value):
    return html.escape(str(value) if value is not None else '—')


def status_rows(data, fields):
    return ''.join(f'<li>{rendered(label)}: {rendered(data.get(key))}</li>' for label, key in fields)


def diagnostics_rows(data):
    return ''.join(f'<li>{rendered(item)}</li>' for item in data.get('diagnostics', []))


def warehouse_sections(warehouses):
    sections = []
    for name, state in warehouses.items():
        state['waiting'] = WAITING_REASONS.get(state.get('waiting'), state.get('waiting'))
        fields = [('Последняя отправка WB', 'last_response'), *STOCK_COUNTS]
        diagnostics = diagnostics_rows(state)
        details = f'<details><summary>Диагностика</summary><ul>{diagnostics}</ul></details>' if diagnostics else ''
        sections.append(f'<h2>{rendered(name)}</h2><ul>{status_rows(state, fields)}</ul>{details}')
    return ''.join(sections)


def fbs_section(state):
    fields = [('Свободных кодов', 'available_codes'), ('Состояние', 'waiting')]
    supplies = ''.join(f'<li>{rendered(supply.get("id"))}, склад {rendered(supply.get("warehouse_id"))}</li>'
                       for supply in state.get('supplies', []))
    orders = ''.join(f'<li>{rendered(order.get("id"))}, {rendered(order.get("article"))}, '
                     f'склад {rendered(order.get("warehouse_id"))}, {rendered(order.get("state"))}, '
                     f'{rendered(order.get("detail"))}, поставка {rendered(order.get("supply_id"))}</li>'
                     for order in state.get('orders', []))
    return (f'<h2>Маркированные задания FBS</h2><ul>{status_rows(state, fields)}</ul>'
            f'<h3>Поставки</h3><ul>{supplies}</ul><h3>Задания</h3><ul>{orders}</ul>')


@app.get('/', response_class=HTMLResponse)
def status():
    if app.state.runtime_task.done():
        return HTMLResponse('<html lang="ru"><body>Синхронизация остановлена из-за ошибки.</body></html>', status_code=503)
    data = read_status(app.state.settings.database_path)
    data['waiting'] = WAITING_REASONS.get(data.get('waiting'), data.get('waiting'))
    fields = [('Время файла', 'file_time'), ('Обнаружение', 'detected_at'),
              ('Последний проход', 'last_pass')]
    if data.get('warehouses'):
        details = warehouse_sections(data['warehouses']) + fbs_section(data.get('fbs', {}))
    else:
        fields.extend([('Последняя отправка WB', 'last_response'), ('Последнее контрольное чтение', 'last_checked'),
                       *STOCK_COUNTS])
        details = f'<h2>Диагностика</h2><ul>{diagnostics_rows(data)}</ul>'
    rows = status_rows(data, fields)
    detected = data.get('detected_at')
    end = datetime.now(timezone.utc)
    stock_states = tuple(data.get('warehouses', {}).values()) or (data,)
    if all(not state.get('pending') and not state.get('waiting') and state.get('last_response')
           for state in stock_states):
        end = max(datetime.fromisoformat(state['last_response']) for state in stock_states)
    delay = max(0, int((end - datetime.fromisoformat(detected)).total_seconds())) if detected else None
    delay_text = str(delay) if delay is not None else '—'
    return (f'<html lang="ru"><head><meta charset="utf-8"><title>Статус остатков</title></head>'
            f'<body><h1>Статус остатков</h1><ul>{rows}<li>Задержка с обнаружения, с: {delay_text}</li>'
            f'</ul>{details}</body></html>')
