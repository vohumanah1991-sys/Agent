"""Regression coverage for preserving local commits during ``hermes update``."""

from __future__ import annotations

import subprocess
from pathlib import Path

import pytest


def _git(cwd: Path, *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [
            "git",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "user.name=test",
            "-c",
            "commit.gpgsign=false",
            *args,
        ],
        cwd=cwd,
        check=True,
        capture_output=True,
        text=True,
    )


@pytest.mark.live_system_guard_bypass
def test_carried_local_commits_are_detected_against_fetched_target(tmp_path: Path):
    """A local hotfix must be detected before checkout/reset can discard it."""
    from hermes_cli.update_cmd import _carried_local_commit_count

    seed = tmp_path / "seed"
    seed.mkdir()
    _git(seed, "init")
    (seed / "tracked.txt").write_text("base\n", encoding="utf-8")
    _git(seed, "add", "tracked.txt")
    _git(seed, "commit", "--no-verify", "-m", "base")
    _git(seed, "branch", "-M", "main")
    target = _git(seed, "rev-parse", "HEAD").stdout.strip()

    (seed / "hotfix.txt").write_text("required local fix\n", encoding="utf-8")
    _git(seed, "add", "hotfix.txt")
    _git(seed, "commit", "--no-verify", "-m", "local hotfix")
    _git(seed, "update-ref", "refs/remotes/origin/main", target)

    assert _carried_local_commit_count(["git"], seed, "main") == 1
