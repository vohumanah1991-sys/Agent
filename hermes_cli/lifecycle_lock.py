"""Atomic, cross-process serialization for gateway lifecycle mutations."""

from __future__ import annotations

import os
import threading
from pathlib import Path
from typing import Optional

from hermes_constants import get_hermes_home

if os.name == "nt":  # pragma: no cover - exercised on Windows CI
    import msvcrt
else:
    import fcntl


_owned: dict[Path, tuple[object, int, int]] = {}
_owned_lock = threading.Lock()


class LifecycleContentionError(RuntimeError):
    """Raised when another thread or process owns the lifecycle operation."""


def _default_path() -> Path:
    # HERMES_HOME is intentionally profile/process-home scoped: independent
    # installations must not serialize unrelated users or profiles, while all
    # lifecycle writers for one installation share this exact durable path.
    return get_hermes_home() / "gateway" / "lifecycle.lock"


class LifecycleLock:
    """A non-blocking lifecycle lock released by the OS if its owner dies.

    The in-process reference count makes nested update -> launchd calls safe,
    while the advisory OS lock rejects a concurrent CLI process before it can
    issue a conflicting service mutation. A leftover lock *file* is harmless:
    only the live file descriptor owns the lock.
    """

    def __init__(self, path: Optional[Path] = None):
        self.path = (path or _default_path()).resolve()
        self._acquired = False

    def acquire(self) -> bool:
        if self._acquired:
            return True
        owner = threading.get_ident()
        with _owned_lock:
            owned = _owned.get(self.path)
            if owned is not None:
                handle, count, owning_thread = owned
                if owning_thread != owner:
                    return False
                _owned[self.path] = (handle, count + 1, owner)
                self._acquired = True
                return True
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                handle = open(self.path, "a+", encoding="utf-8")
                if os.name == "nt":  # pragma: no cover
                    handle.seek(0)
                    # msvcrt locks a byte range rather than a file descriptor;
                    # seed that byte so a newly-created empty lock file is lockable.
                    if not handle.read(1):
                        handle.seek(0)
                        handle.write("0")
                        handle.flush()
                    handle.seek(0)
                    try:
                        msvcrt.locking(handle.fileno(), msvcrt.LK_NBLCK, 1)
                    except OSError:
                        handle.close()
                        return False
                else:
                    try:
                        fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except OSError:
                        handle.close()
                        return False
            except OSError:
                return False
            _owned[self.path] = (handle, 1, owner)
            self._acquired = True
            return True

    def release(self) -> None:
        if not self._acquired:
            return
        self._acquired = False
        with _owned_lock:
            owned = _owned.get(self.path)
            if owned is None:
                return
            handle, count, owner = owned
            if owner != threading.get_ident():
                raise RuntimeError("lifecycle lock released by non-owner thread")
            if count > 1:
                _owned[self.path] = (handle, count - 1, owner)
                return
            _owned.pop(self.path, None)
            try:
                if os.name == "nt":  # pragma: no cover
                    handle.seek(0)
                    msvcrt.locking(handle.fileno(), msvcrt.LK_UNLCK, 1)
                else:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            except OSError:
                pass
            finally:
                handle.close()

    def __enter__(self) -> "LifecycleLock":
        if not self.acquire():
            raise RuntimeError("another Hermes lifecycle operation is active")
        return self

    def __exit__(self, exc_type, exc, traceback) -> None:
        self.release()


def lifecycle_lock_owned_by_current_thread(path: Optional[Path] = None) -> bool:
    """Return whether this thread owns the authoritative lifecycle lock.

    Receipt minting uses this as a fail-closed ownership assertion: a process
    cannot label a stop/restart as authorized unless the signal and receipt are
    serialized under the same lock used by every lifecycle mutation.
    """
    resolved = (path or _default_path()).resolve()
    with _owned_lock:
        owned = _owned.get(resolved)
        return owned is not None and owned[2] == threading.get_ident()


def lifecycle_serialized(operation: str):
    """Decorate a service mutation with the process-wide lifecycle lock."""
    def decorate(func):
        def wrapped(*args, **kwargs):
            lock = LifecycleLock()
            if not lock.acquire():
                raise LifecycleContentionError(
                    f"Refusing {operation}: another Hermes lifecycle operation is active"
                )
            try:
                return func(*args, **kwargs)
            finally:
                lock.release()
        wrapped.__name__ = func.__name__
        wrapped.__doc__ = func.__doc__
        return wrapped
    return decorate
