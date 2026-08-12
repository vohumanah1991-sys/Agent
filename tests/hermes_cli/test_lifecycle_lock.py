"""Regression coverage for cross-process gateway lifecycle serialization."""

import os
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_cli.lifecycle_lock import LifecycleContentionError, LifecycleLock, lifecycle_serialized


def test_lifecycle_lock_refuses_a_competing_subprocess_then_acquires(tmp_path):
    path = tmp_path / "gateway" / "lifecycle.lock"
    source_root = Path(__file__).resolve().parents[2]
    env = os.environ.copy()
    env["PYTHONPATH"] = str(source_root) + os.pathsep + env.get("PYTHONPATH", "")
    child = subprocess.Popen(
        [
            sys.executable,
            "-c",
            (
                "import sys,time; from pathlib import Path; "
                "from hermes_cli.lifecycle_lock import LifecycleLock; "
                "lock=LifecycleLock(Path(sys.argv[1])); "
                "assert lock.acquire(); print('locked', flush=True); time.sleep(30)"
            ),
            str(path),
        ],
        cwd=source_root,
        env=env,
        stdout=subprocess.PIPE,
        text=True,
    )
    try:
        assert child.stdout is not None
        assert child.stdout.readline().strip() == "locked"
        contender = LifecycleLock(path)
        assert contender.acquire() is False
    finally:
        child.terminate()
        child.wait(timeout=5)

    assert contender.acquire() is True
    contender.release()


def test_lifecycle_lock_releases_after_exception_and_ignores_stale_file(tmp_path):
    path = tmp_path / "gateway" / "lifecycle.lock"
    path.parent.mkdir()
    path.write_text("stale pid record", encoding="utf-8")

    with pytest.raises(RuntimeError):
        with LifecycleLock(path):
            raise RuntimeError("simulated lifecycle failure")

    next_owner = LifecycleLock(path)
    assert next_owner.acquire() is True
    next_owner.release()


def test_lifecycle_lock_is_reentrant_for_update_to_launchd_nesting(tmp_path):
    path = tmp_path / "gateway" / "lifecycle.lock"
    outer = LifecycleLock(path)
    inner = LifecycleLock(path)

    assert outer.acquire() is True
    assert inner.acquire() is True
    outer.release()
    # The nested lifecycle operation still owns the lock.
    assert inner.acquire() is True
    inner.release()
    inner.release()


def test_lifecycle_lock_refuses_a_competing_thread_but_allows_owner_nesting(tmp_path):
    path = tmp_path / "gateway" / "lifecycle.lock"
    owner = LifecycleLock(path)
    assert owner.acquire() is True
    result = []

    contender = threading.Thread(
        target=lambda: result.append(LifecycleLock(path).acquire())
    )
    contender.start()
    contender.join(timeout=2)

    assert result == [False]
    nested = LifecycleLock(path)
    assert nested.acquire() is True
    nested.release()
    owner.release()


def test_lifecycle_serialized_raises_typed_contention(tmp_path, monkeypatch):
    from hermes_cli import lifecycle_lock

    path = tmp_path / "gateway" / "lifecycle.lock"
    monkeypatch.setattr(lifecycle_lock, "_default_path", lambda: path)
    owner = LifecycleLock(path)
    assert owner.acquire() is True

    @lifecycle_serialized("gateway service restart")
    def restart():
        raise AssertionError("must not run under contention")

    result = []

    def contender():
        with pytest.raises(LifecycleContentionError):
            restart()
        result.append("refused")

    thread = threading.Thread(target=contender)
    thread.start()
    thread.join(timeout=2)
    owner.release()
    assert result == ["refused"]


def test_service_owner_does_not_sigusr1_target_while_holding_lifecycle_lock(
    tmp_path, monkeypatch
):
    """The service owner uses signed SIGTERM instead of deadlocking on SIGUSR1."""
    from hermes_cli import gateway

    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    monkeypatch.setattr(gateway, "_is_pid_ancestor_of_current_process", lambda _pid: True)
    monkeypatch.setattr(
        gateway.os,
        "kill",
        lambda *_args: pytest.fail("SIGUSR1 must not be sent while lock is owned"),
    )
    lock = LifecycleLock(tmp_path / "gateway" / "lifecycle.lock")
    assert lock.acquire()
    try:
        assert gateway._request_gateway_self_restart(12345) is False
        assert gateway._graceful_restart_via_sigusr1(12345, 1.0) is False
    finally:
        lock.release()


def test_gateway_restart_contention_exits_nonzero(monkeypatch, tmp_path):
    from hermes_cli import gateway

    plist = tmp_path / "ai.hermes.gateway.plist"
    plist.touch()
    monkeypatch.setattr(gateway, "is_managed", lambda: False)
    monkeypatch.setattr(gateway, "supports_systemd_services", lambda: False)
    monkeypatch.setattr(gateway, "is_macos", lambda: True)
    monkeypatch.setattr(gateway, "get_launchd_plist_path", lambda: plist)
    monkeypatch.setattr(
        gateway,
        "launchd_restart",
        lambda: (_ for _ in ()).throw(LifecycleContentionError("lifecycle busy")),
    )

    with pytest.raises(SystemExit) as exc_info:
        gateway.gateway_command(
            SimpleNamespace(gateway_command="restart", system=False, all=False)
        )

    assert exc_info.value.code == 1
