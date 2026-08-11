"""Regression coverage for cross-process gateway lifecycle serialization."""

import os
import subprocess
import sys
from pathlib import Path

import pytest

from hermes_cli.lifecycle_lock import LifecycleLock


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
