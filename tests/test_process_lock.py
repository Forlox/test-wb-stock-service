import subprocess
import sys

from app.process_lock import ProcessLock


def test_process_lock_excludes_another_process_and_is_released(tmp_path):
    database = tmp_path / 'service.sqlite3'
    lock = ProcessLock(database)
    lock.acquire()
    code = ('from pathlib import Path; from app.process_lock import ProcessLock; '
            f'lock = ProcessLock(Path({str(database)!r})); lock.acquire(); lock.release()')
    try:
        blocked = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True)
        assert blocked.returncode != 0
        assert 'RuntimeError' in blocked.stderr
    finally:
        lock.release()
    allowed = subprocess.run([sys.executable, '-c', code], capture_output=True, text=True)
    assert allowed.returncode == 0, allowed.stderr
