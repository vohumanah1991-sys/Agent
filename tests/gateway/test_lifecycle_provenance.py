from __future__ import annotations

import json
import os
import stat
from pathlib import Path

import pytest


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    monkeypatch.setenv("HERMES_HOME", str(tmp_path))
    return tmp_path


def test_signed_authorization_is_bound_single_use_and_durable(home: Path) -> None:
    from gateway import lifecycle_provenance as lp

    receipt = lp.issue_authorization(
        action="stop",
        target_pid=123,
        target_start_token="start-123",
        actor="hermes-cli",
        reason="operator requested stop",
        home=home,
        now=1_000.0,
        ttl_seconds=30,
        require_lifecycle_lock=False,
    )

    key_mode = stat.S_IMODE(lp.key_path(home).stat().st_mode)
    assert key_mode == 0o600
    assert lp.consume_authorization(
        receipt.authorization_id,
        action="stop",
        target_pid=123,
        target_start_token="start-123",
        home=home,
        now=1_010.0,
    ) is not None
    assert lp.consume_authorization(
        receipt.authorization_id,
        action="stop",
        target_pid=123,
        target_start_token="start-123",
        home=home,
        now=1_011.0,
    ) is None
    records = [json.loads(line) for line in lp.audit_path(home).read_text().splitlines()]
    assert [record["event"] for record in records] == ["authorized", "consumed"]
    assert records[0]["authorization_id"] == receipt.authorization_id


def test_receipt_rejects_tamper_wrong_target_and_expiry(home: Path) -> None:
    from gateway import lifecycle_provenance as lp

    receipt = lp.issue_authorization(
        action="restart",
        target_pid=456,
        target_start_token="start-456",
        actor="gateway",
        reason="in-band restart",
        home=home,
        now=2_000.0,
        ttl_seconds=10,
        require_lifecycle_lock=False,
    )
    path = lp.pending_receipt_path(receipt.authorization_id, home)
    payload = json.loads(path.read_text())
    payload["reason"] = "tampered"
    path.write_text(json.dumps(payload))
    assert lp.consume_authorization(
        receipt.authorization_id,
        action="restart",
        target_pid=456,
        target_start_token="start-456",
        home=home,
        now=2_001.0,
    ) is None

    fresh = lp.issue_authorization(
        action="stop",
        target_pid=789,
        target_start_token="start-789",
        actor="hermes-cli",
        reason="stop",
        home=home,
        now=3_000.0,
        ttl_seconds=10,
        require_lifecycle_lock=False,
    )
    assert lp.consume_authorization(
        fresh.authorization_id,
        action="stop",
        target_pid=789,
        target_start_token="wrong",
        home=home,
        now=3_001.0,
    ) is None
    assert lp.consume_authorization(
        fresh.authorization_id,
        action="stop",
        target_pid=789,
        target_start_token="start-789",
        home=home,
        now=3_011.0,
    ) is None


def test_unreceipted_signal_is_persisted_as_visible_incident(home: Path) -> None:
    from gateway import lifecycle_provenance as lp

    incident = lp.record_unreceipted_signal(
        signal_name="SIGTERM",
        target_pid=os.getpid(),
        target_start_token="self-start",
        home=home,
        now=4_000.0,
    )
    assert incident["event"] == "unreceipted_signal"
    assert incident["classification"] == "external_signal_sender_unknown"
    persisted = [json.loads(line) for line in lp.incident_path(home).read_text().splitlines()]
    assert persisted == [incident]


def test_planned_restart_marker_consumes_restart_receipt(
    home: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gateway import status

    monkeypatch.setattr(status, "_get_process_hermes_home", lambda: home)
    monkeypatch.setattr(status, "_get_process_start_time", lambda pid: 55)
    monkeypatch.setattr(
        status,
        "_get_planned_stop_marker_path",
        lambda: home / ".gateway-planned-stop.json",
    )
    assert status.write_planned_stop_marker(
        os.getpid(),
        action="restart",
        actor="test restart sender",
    )
    marker = json.loads((home / ".gateway-planned-stop.json").read_text())
    assert marker["action"] == "restart"
    assert status.consume_planned_stop_marker_for_self()


def test_inband_restart_retains_lifecycle_owner_until_caller_releases(home: Path) -> None:
    from gateway import lifecycle_provenance as lp
    from hermes_cli.lifecycle_lock import lifecycle_lock_owned_by_current_thread

    authorization_id, lock = lp.begin_inband_restart(
        actor="gateway:/restart",
        reason="test retained owner",
        home=home,
    )
    lock_path = home / "gateway" / "lifecycle.lock"
    assert authorization_id
    assert lifecycle_lock_owned_by_current_thread(lock_path)
    lock.release()
    assert not lifecycle_lock_owned_by_current_thread(lock_path)


def test_authorization_requires_lifecycle_owner_by_default(home: Path) -> None:
    from gateway import lifecycle_provenance as lp
    from hermes_cli.lifecycle_lock import LifecycleLock

    with pytest.raises(lp.LifecycleAuthorizationError):
        lp.issue_authorization(
            action="stop",
            target_pid=1,
            target_start_token="one",
            actor="test",
            reason="not locked",
            home=home,
        )

    lock = LifecycleLock(home / "gateway" / "lifecycle.lock")
    assert lock.acquire()
    try:
        receipt = lp.issue_authorization(
            action="stop",
            target_pid=1,
            target_start_token="one",
            actor="test",
            reason="locked",
            home=home,
        )
    finally:
        lock.release()
    assert receipt.authorization_id


def test_key_symlink_is_rejected(home: Path) -> None:
    from gateway.lifecycle_provenance import (
        LifecycleAuthorizationError,
        issue_authorization,
        key_path,
    )
    from hermes_cli.lifecycle_lock import LifecycleLock

    target = home / "outside-key"
    target.write_bytes(b"x" * 32)
    target.chmod(0o600)
    path = key_path(home)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.symlink_to(target)
    lock = LifecycleLock(home / "gateway" / "lifecycle.lock")
    assert lock.acquire()
    try:
        with pytest.raises(LifecycleAuthorizationError):
            issue_authorization(
                action="stop",
                target_pid=os.getpid(),
                target_start_token="test",
                actor="test",
                reason="symlink rejection",
                home=home,
            )
    finally:
        lock.release()


def test_root_issued_authorization_is_handed_to_service_identity(
    home: Path, monkeypatch
) -> None:
    from gateway import lifecycle_provenance as lp
    from hermes_cli.lifecycle_lock import LifecycleLock

    lock = LifecycleLock(home / "gateway" / "lifecycle.lock")
    assert lock.acquire()
    authorization = lp.issue_authorization(
        action="restart",
        target_pid=31337,
        target_start_token="target-token",
        actor="root-service-command",
        reason="system service restart",
        home=home,
    )
    marker = home / ".gateway-planned-stop.json"
    marker.write_text("{}", encoding="utf-8")
    marker.chmod(0o600)

    monkeypatch.setattr(lp.os, "geteuid", lambda: 0)
    monkeypatch.setattr(
        lp,
        "_target_process_identity",
        lambda _pid: (os.getuid(), os.getgid()),
    )
    lp.handoff_authorization_to_process(
        authorization.authorization_id,
        31337,
        home=home,
        extra_paths=(marker,),
    )
    lock.release()

    for path in (
        lp.key_path(home),
        lp.pending_receipt_path(authorization.authorization_id, home),
        marker,
        home / "gateway" / "lifecycle.lock",
    ):
        assert path.stat().st_uid == os.getuid()
        assert path.stat().st_gid == os.getgid()
        assert stat.S_IMODE(path.stat().st_mode) == 0o600


def test_handoff_targets_distinct_system_service_uid(home: Path, monkeypatch) -> None:
    from gateway import lifecycle_provenance as lp
    from hermes_cli.lifecycle_lock import LifecycleLock

    lock = LifecycleLock(home / "gateway" / "lifecycle.lock")
    assert lock.acquire()
    authorization = lp.issue_authorization(
        action="stop",
        target_pid=4242,
        target_start_token="service-token",
        actor="root-service-command",
        reason="system service stop",
        home=home,
    )
    marker = home / ".gateway-planned-stop.json"
    marker.write_text("{}", encoding="utf-8")
    calls: list[tuple[Path, int, int]] = []

    monkeypatch.setattr(lp.os, "geteuid", lambda: 0)
    monkeypatch.setattr(lp, "_target_process_identity", lambda _pid: (10501, 10502))
    monkeypatch.setattr(lp, "_path_owned_by", lambda _path, _uid, _gid: True)
    monkeypatch.setattr(
        lp.os,
        "chown",
        lambda path, uid, gid, **_kwargs: calls.append((Path(path), uid, gid)),
    )
    lp.handoff_authorization_to_process(
        authorization.authorization_id,
        4242,
        home=home,
        extra_paths=(marker,),
    )
    lock.release()

    handed_paths = {path for path, uid, gid in calls if (uid, gid) == (10501, 10502)}
    assert lp.key_path(home) in handed_paths
    assert lp.pending_receipt_path(authorization.authorization_id, home) in handed_paths
    assert marker in handed_paths
    assert home / "gateway" / "lifecycle.lock" in handed_paths
