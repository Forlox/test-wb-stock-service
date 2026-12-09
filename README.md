# Сервис остатков WB

Реализован этап B1: проверка настроек, страница статуса и инициализация SQLite. Чтение выгрузки и синхронизация с WB ещё не реализованы.

Скопируйте `.env.example` в `.env`, укажите токен и абсолютный путь к рабочей папке обмена в `STOCKS_DIR`. Образец в `docs/task/` не используется как рабочая выгрузка. Затем выполните `docker compose up --build` и откройте http://localhost:8000/. SQLite сохраняется в томе `service-data` при пересоздании контейнера.

Локально: `python -m venv .venv`, `.venv\Scripts\python -m pip install -r requirements-dev.txt`, `.venv\Scripts\python -m uvicorn app.main:app` и `.venv\Scripts\python -m pytest`.
