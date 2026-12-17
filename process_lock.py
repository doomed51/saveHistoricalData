"""Shared single-instance OS process lock helpers."""

import contextlib
import os


def acquire_lock(path):
    """Take an exclusive non-blocking OS lock on ``path`` and return its handle.

    The lock is held by the open file handle, not a PID check, so a lock file
    left behind by a dead process never blocks a later run. Raises
    ``RuntimeError`` while another live process holds it. The parent directory
    is created when missing.
    """
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    handle = open(path, 'a+', encoding='utf-8')
    try:
        if os.name == 'nt':
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError as exc:
        handle.close()
        raise RuntimeError(
            'another process holds the lock at %s' % path
        ) from exc
    return handle


def release_lock(handle, path):
    """Release a lock from :func:`acquire_lock` and remove its file."""
    try:
        if os.name == 'nt':
            import msvcrt

            handle.seek(0)
            msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    finally:
        handle.close()
        try:
            os.remove(path)
        except FileNotFoundError:
            pass


@contextlib.contextmanager
def process_lock(path):
    """Hold the exclusive lock on ``path`` for the duration of the block."""
    handle = acquire_lock(path)
    try:
        yield handle
    finally:
        release_lock(handle, path)
