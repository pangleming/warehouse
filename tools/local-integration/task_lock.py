"""OS-released lock prevents two ETL runs from writing the same version."""
from contextlib import contextmanager
from pathlib import Path
import os


@contextmanager
def exclusive(path):
    path=Path(path)
    path.parent.mkdir(parents=True,exist_ok=True)
    handle=path.open('a+b')
    if handle.seek(0,os.SEEK_END)==0:
        handle.write(b'0');handle.flush()
    handle.seek(0)
    try:
        if os.name=='nt':
            import msvcrt
            msvcrt.locking(handle.fileno(),msvcrt.LK_NBLCK,1)
        else:
            import fcntl
            fcntl.flock(handle.fileno(),fcntl.LOCK_EX|fcntl.LOCK_NB)
    except OSError:
        handle.close()
        raise SystemExit('Another ETL run holds this version lock; do not launch a duplicate.')
    try:
        yield
    finally:
        handle.seek(0)
        if os.name=='nt':
            msvcrt.locking(handle.fileno(),msvcrt.LK_UNLCK,1)
        else:
            fcntl.flock(handle.fileno(),fcntl.LOCK_UN)
        handle.close()
