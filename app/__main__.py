import asyncio

from app.config import load_settings
from app.runtime import Runtime


if __name__ == '__main__':
    asyncio.run(Runtime(load_settings()).run(once=True))
