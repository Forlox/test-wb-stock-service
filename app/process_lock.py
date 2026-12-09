import os
from pathlib import Path


class ProcessLock:
    """Keep one writer for a database, including across container processes."""

    def __init__(self, database: Path):
        self.path = database.with_name(database.name + '.lock')
        self.stream = None

    def acquire(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        stream = self.path.open('a+b')
        try:
            if os.name == 'nt':
                import msvcrt
                stream.seek(0)
                if not stream.read(1):
                    stream.write(b'0')
                    stream.flush()
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_NBLCK, 1)
            else:
                import fcntl
                fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as error:
            stream.close()
            raise RuntimeError('Другой процесс уже использует базу синхронизации') from error
        self.stream = stream

    def release(self):
        if self.stream is not None:
            self.stream.close()
            self.stream = None
