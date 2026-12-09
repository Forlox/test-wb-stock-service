from dataclasses import dataclass, field
from pathlib import Path
from urllib.parse import urlsplit
import os
import math

from dotenv import dotenv_values

WAREHOUSE_ID = 176488


class ConfigurationError(ValueError):
    pass


@dataclass(frozen=True)
class Settings:
    content_url: str
    marketplace_url: str
    common_url: str
    token: str = field(repr=False)
    stocks_dir: Path
    database_path: Path
    stock_request_interval: float = 2.0
    stock_429_fallback: float = 30.0


def load_settings(env_file: Path = Path('.env')) -> Settings:
    values = {**dotenv_values(env_file), **os.environ}
    names = ('WB_CONTENT_API_URL', 'WB_MARKETPLACE_API_URL', 'WB_COMMON_API_URL', 'WB_API_TOKEN', 'STOCKS_DIR')
    for name in names:
        if not (values.get(name) or '').strip():
            raise ConfigurationError(f'Не задана настройка {name}')
    for name in names[:3]:
        try:
            url = urlsplit(values[name])
            # Port is optional; parsing it validates malformed port values.
            valid = url.scheme == 'https' and bool(url.hostname) and not url.username and not url.password and not url.query and not url.fragment and not any(char.isspace() or ord(char) < 32 or ord(char) == 127 for char in values[name])
            _ = url.port
        except ValueError:
            valid = False
        if not valid:
            raise ConfigurationError(f'Некорректный адрес в настройке {name}')
    numbers = []
    for name, default in (('WB_STOCK_REQUEST_INTERVAL_SECONDS', '2'), ('WB_STOCK_429_FALLBACK_SECONDS', '30')):
        try:
            number = float(values.get(name, default))
            if not math.isfinite(number) or number <= 0:
                raise ValueError
        except (TypeError, ValueError):
            raise ConfigurationError(f'Некорректное значение настройки {name}') from None
        numbers.append(number)
    return Settings(values[names[0]], values[names[1]], values[names[2]], values[names[3]], Path(values['STOCKS_DIR']), Path(values.get('DATABASE_PATH') or 'data/service.sqlite3'), *numbers)
