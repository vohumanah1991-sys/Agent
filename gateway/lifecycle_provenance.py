"""Authenticated, durable provenance for gateway lifecycle signals.

A PID marker is coordination, not authority.  This module binds each authorized
stop/restart/takeover to a short-lived HMAC receipt issued while the caller owns
the one profile-scoped lifecycle lock.  The target consumes one exact receipt;
anything else is persisted as an unreceipted signal incident.
"""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import secrets
import stat
import time
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Optional

from agent.redact import redact_sensitive_text
from hermes_constants import get_hermes_home

_SCHEMA = 1
_DEFAULT_TTL_SECONDS = 120
_ALLOWED_ACTIONS = frozenset({"stop", "restart", "takeover"})


class LifecycleAuthorizationError(RuntimeError):
    """Raised when lifecycle authority cannot be proven."""


def _fsync_directory(path: Path) -> None:
    """Best-effort directory sync for durable create/replace operations."""
    try:
        fd = os.open(str(path), os.O_RDONLY)
    except OSError:
        return
    try:
        os.fsync(fd)
    except OSError:
        pass
    finally:
        os.close(fd)


@dataclass(frozen=True)
class LifecycleAuthorization:
    schema: int
    authorization_id: str
    action: str
    actor: str
    reason: str
    issuer_pid: int
    issuer_start_token: str
    target_pid: int
    target_start_token: str
    issued_at: float
    expires_at: float
    signature: str


def _home(home: Optional[Path] = None) -> Path:
    return (home or get_hermes_home()).expanduser().resolve()


def key_path(home: Optional[Path] = None) -> Path:
    return _home(home) / "state" / "lifecycle-provenance.key"


def _pending_dir(home: Optional[Path] = None) -> Path:
    return _home(home) / "state" / "lifecycle-receipts" / "pending"


def _consumed_dir(home: Optional[Path] = None) -> Path:
    return _home(home) / "state" / "lifecycle-receipts" / "consumed"


def pending_receipt_path(authorization_id: str, home: Optional[Path] = None) -> Path:
    return _pending_dir(home) / f"{authorization_id}.json"


def audit_path(home: Optional[Path] = None) -> Path:
    return _home(home) / "logs" / "gateway-lifecycle-audit.jsonl"


def incident_path(home: Optional[Path] = None) -> Path:
    return _home(home) / "state" / "gateway-lifecycle-incidents.jsonl"


def _target_process_identity(target_pid: int) -> tuple[int, int]:
    status_path = Path("/proc") / str(int(target_pid)) / "status"
    try:
        fields: dict[str, list[str]] = {}
        for line in status_path.read_text(encoding="utf-8").splitlines():
            key, separator, value = line.partition(":")
            if separator:
                fields[key] = value.split()
        return int(fields["Uid"][1]), int(fields["Gid"][1])
    except (KeyError, OSError, TypeError, ValueError) as exc:
        raise LifecycleAuthorizationError(
            f"cannot resolve service identity for lifecycle target PID {target_pid}"
        ) from exc


def _path_owned_by(path: Path, uid: int, gid: int) -> bool:
    metadata = path.stat()
    return metadata.st_uid == uid and metadata.st_gid == gid


def handoff_authorization_to_process(
    authorization_id: str,
    target_pid: int,
    *,
    home: Optional[Path] = None,
    extra_paths: tuple[Path, ...] = (),
) -> None:
    """Hand a root-issued receipt to the non-root system-service identity.

    System-scope systemd commands run as root while the unit normally runs as
    ``User=...``. The root caller retains the lifecycle lock through signal
    delivery, but the target must be able to traverse receipt directories, read
    the HMAC key/receipt/marker, and own the lock for future in-band restarts.
    Same-identity and non-Linux callers require no handoff.
    """
    if os.name != "posix" or not hasattr(os, "geteuid") or os.geteuid() != 0:
        return
    uid, gid = _target_process_identity(target_pid)

    root = _home(home)
    pending = pending_receipt_path(authorization_id, root)
    directories = {
        root / "state",
        _pending_dir(root).parent,
        _pending_dir(root),
        _consumed_dir(root),
    }
    files = {
        key_path(root),
        pending,
        audit_path(root),
        root / "gateway" / "lifecycle.lock",
        *extra_paths,
    }
    try:
        for path in directories:
            if path.exists():
                if path.is_symlink() or not path.is_dir():
                    raise LifecycleAuthorizationError(
                        f"refusing unsafe lifecycle directory handoff: {path.name}"
                    )
                os.chown(path, uid, gid, follow_symlinks=False)
                path.chmod(0o700)
        for path in files:
            if path.exists():
                if path.is_symlink() or not path.is_file():
                    raise LifecycleAuthorizationError(
                        f"refusing unsafe lifecycle file handoff: {path.name}"
                    )
                os.chown(path, uid, gid, follow_symlinks=False)
                path.chmod(0o600)
        for path in (key_path(root), pending):
            if not _path_owned_by(path, uid, gid):
                raise LifecycleAuthorizationError(
                    f"lifecycle authorization ownership handoff failed for {path.name}"
                )
    except OSError as exc:
        raise LifecycleAuthorizationError(
            "could not hand lifecycle authorization to the system service user"
        ) from exc


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, timezone.utc).isoformat()


def _append_jsonl(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    encoded = (json.dumps(payload, sort_keys=True, separators=(",", ":")) + "\n").encode()
    fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
    try:
        os.write(fd, encoded)
        os.fsync(fd)
    finally:
        os.close(fd)


def _atomic_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(f".{path.name}.{os.getpid()}.{secrets.token_hex(4)}.tmp")
    fd = os.open(temp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        data = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode()
        os.write(fd, data)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(temp, path)
    _fsync_directory(path.parent)


def _load_or_create_key(home: Optional[Path] = None) -> bytes:
    path = key_path(home)
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    try:
        path.parent.chmod(0o700)
    except OSError as exc:
        raise LifecycleAuthorizationError(
            "lifecycle provenance key directory is not private"
        ) from exc
    nofollow = getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | nofollow, 0o600)
    except FileExistsError:
        fd = None
    if fd is not None:
        try:
            key = secrets.token_bytes(32)
            os.write(fd, key)
            os.fsync(fd)
        finally:
            os.close(fd)
        _fsync_directory(path.parent)
    try:
        read_fd = os.open(path, os.O_RDONLY | nofollow)
    except OSError as exc:
        raise LifecycleAuthorizationError(
            "lifecycle provenance key cannot be opened safely"
        ) from exc
    try:
        metadata = os.fstat(read_fd)
        if not stat.S_ISREG(metadata.st_mode) or metadata.st_nlink != 1:
            raise LifecycleAuthorizationError(
                "lifecycle provenance key must be one regular single-link file"
            )
        if hasattr(os, "getuid") and metadata.st_uid != os.getuid():
            raise LifecycleAuthorizationError(
                "lifecycle provenance key is not owned by this user"
            )
        mode = metadata.st_mode & 0o777
        chunks: list[bytes] = []
        while True:
            chunk = os.read(read_fd, 4096)
            if not chunk:
                break
            chunks.append(chunk)
        key = b"".join(chunks)
    finally:
        os.close(read_fd)
    if mode & 0o077:
        raise LifecycleAuthorizationError(
            f"lifecycle provenance key has unsafe permissions {oct(mode)}"
        )
    if len(key) < 32:
        raise LifecycleAuthorizationError("lifecycle provenance key is invalid")
    return key


def _unsigned(payload: dict[str, Any]) -> bytes:
    body = {key: value for key, value in payload.items() if key != "signature"}
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def _sign(payload: dict[str, Any], key: bytes) -> str:
    return hmac.new(key, _unsigned(payload), hashlib.sha256).hexdigest()


def _start_token(pid: int) -> str:
    try:
        from gateway.status import get_process_start_time

        value = get_process_start_time(pid)
        return "" if value is None else str(value)
    except Exception:
        return ""


def issue_authorization(
    *,
    action: str,
    target_pid: int,
    target_start_token: Any,
    actor: str,
    reason: str,
    home: Optional[Path] = None,
    now: Optional[float] = None,
    ttl_seconds: int = _DEFAULT_TTL_SECONDS,
    issuer_pid: Optional[int] = None,
    issuer_start_token: Optional[Any] = None,
    require_lifecycle_lock: bool = True,
) -> LifecycleAuthorization:
    """Mint and durably persist one signed lifecycle authorization."""
    if action not in _ALLOWED_ACTIONS:
        raise LifecycleAuthorizationError(f"unsupported lifecycle action: {action}")
    if require_lifecycle_lock:
        from hermes_cli.lifecycle_lock import lifecycle_lock_owned_by_current_thread

        lock_path = _home(home) / "gateway" / "lifecycle.lock"
        if not lifecycle_lock_owned_by_current_thread(lock_path):
            raise LifecycleAuthorizationError(
                "lifecycle authorization requires ownership of lifecycle.lock"
            )
    ts = time.time() if now is None else float(now)
    ttl = max(1, min(600, int(ttl_seconds)))
    issuer = os.getpid() if issuer_pid is None else int(issuer_pid)
    payload: dict[str, Any] = {
        "schema": _SCHEMA,
        "authorization_id": secrets.token_hex(16),
        "action": action,
        "actor": redact_sensitive_text(str(actor or "unknown"), force=True)[:120],
        "reason": redact_sensitive_text(str(reason or ""), force=True)[:500],
        "issuer_pid": issuer,
        "issuer_start_token": str(
            _start_token(issuer) if issuer_start_token is None else issuer_start_token
        ),
        "target_pid": int(target_pid),
        "target_start_token": str(target_start_token or ""),
        "issued_at": ts,
        "expires_at": ts + ttl,
    }
    payload["signature"] = _sign(payload, _load_or_create_key(home))
    receipt = LifecycleAuthorization(**payload)
    _atomic_json(pending_receipt_path(receipt.authorization_id, home), payload)
    _append_jsonl(
        audit_path(home),
        {
            "schema": _SCHEMA,
            "event": "authorized",
            "authorization_id": receipt.authorization_id,
            "action": action,
            "actor": receipt.actor,
            "target_pid": receipt.target_pid,
            "target_start_token": receipt.target_start_token,
            "at": _iso(ts),
        },
    )
    return receipt


def validate_authorization(
    authorization_id: str,
    *,
    action: str,
    target_pid: int,
    target_start_token: Any,
    home: Optional[Path] = None,
    now: Optional[float] = None,
) -> bool:
    """Non-destructively verify an exact pending receipt."""
    path = pending_receipt_path(str(authorization_id or ""), home)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            return False
        signature = str(payload.get("signature") or "")
        if not hmac.compare_digest(signature, _sign(payload, _load_or_create_key(home))):
            return False
        ts = time.time() if now is None else float(now)
        return (
            int(payload.get("schema") or 0) == _SCHEMA
            and payload.get("authorization_id") == authorization_id
            and payload.get("action") == action
            and int(payload.get("target_pid") or -1) == int(target_pid)
            and str(payload.get("target_start_token") or "")
            == str(target_start_token or "")
            and ts >= float(payload.get("issued_at") or 0) - 5
            and ts <= float(payload.get("expires_at") or 0)
        )
    except (OSError, ValueError, TypeError, KeyError, LifecycleAuthorizationError):
        return False


def consume_authorization(
    authorization_id: str,
    *,
    action: str,
    target_pid: int,
    target_start_token: Any,
    home: Optional[Path] = None,
    now: Optional[float] = None,
) -> Optional[LifecycleAuthorization]:
    """Consume exactly one matching valid receipt; return None on any mismatch."""
    path = pending_receipt_path(str(authorization_id or ""), home)
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            return None
        signature = str(payload.get("signature") or "")
        if not hmac.compare_digest(signature, _sign(payload, _load_or_create_key(home))):
            return None
        ts = time.time() if now is None else float(now)
        if int(payload.get("schema", 0)) != _SCHEMA:
            return None
        if payload.get("authorization_id") != authorization_id:
            return None
        if payload.get("action") != action:
            return None
        if int(payload.get("target_pid")) != int(target_pid):
            return None
        if str(payload.get("target_start_token") or "") != str(target_start_token or ""):
            return None
        if ts < float(payload.get("issued_at", 0)) - 5 or ts > float(payload.get("expires_at", 0)):
            return None
        receipt = LifecycleAuthorization(**payload)
        destination = _consumed_dir(home) / path.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        os.replace(path, destination)
        _fsync_directory(path.parent)
        if destination.parent != path.parent:
            _fsync_directory(destination.parent)
        _append_jsonl(
            audit_path(home),
            {
                "schema": _SCHEMA,
                "event": "consumed",
                "authorization_id": receipt.authorization_id,
                "action": action,
                "target_pid": int(target_pid),
                "target_start_token": str(target_start_token or ""),
                "at": _iso(ts),
            },
        )
        return receipt
    except (OSError, ValueError, TypeError, KeyError, LifecycleAuthorizationError):
        return None


def record_unreceipted_signal(
    *,
    signal_name: str,
    target_pid: int,
    target_start_token: Any,
    home: Optional[Path] = None,
    now: Optional[float] = None,
) -> dict[str, Any]:
    """Persist a visible, sender-agnostic incident for an unauthorized signal."""
    ts = time.time() if now is None else float(now)
    payload: dict[str, Any] = {
        "schema": _SCHEMA,
        "event": "unreceipted_signal",
        "incident_id": f"gli_{int(ts * 1_000_000)}_{secrets.token_hex(4)}",
        "classification": "external_signal_sender_unknown",
        "signal": str(signal_name),
        "target_pid": int(target_pid),
        "target_start_token": str(target_start_token or ""),
        "at": _iso(ts),
    }
    _append_jsonl(incident_path(home), payload)
    _append_jsonl(audit_path(home), payload)
    return payload


def begin_inband_restart(
    *, actor: str, reason: str, home: Optional[Path] = None
) -> tuple[str, Any]:
    """Authorize a restart and retain exclusive ownership through its drain."""
    from hermes_cli.lifecycle_lock import LifecycleLock

    lock = LifecycleLock(_home(home) / "gateway" / "lifecycle.lock")
    if not lock.acquire():
        raise LifecycleAuthorizationError("another lifecycle operation is active")
    try:
        pid = os.getpid()
        token = _start_token(pid)
        receipt = issue_authorization(
            action="restart",
            target_pid=pid,
            target_start_token=token,
            actor=actor,
            reason=reason,
            home=home,
        )
        consumed = consume_authorization(
            receipt.authorization_id,
            action="restart",
            target_pid=pid,
            target_start_token=token,
            home=home,
        )
        if consumed is None:
            raise LifecycleAuthorizationError("restart receipt could not be consumed")
        return receipt.authorization_id, lock
    except Exception:
        lock.release()
        raise


def authorize_inband_restart(*, actor: str, reason: str, home: Optional[Path] = None) -> str:
    """Compatibility helper for callers that need a receipt but no long drain."""
    authorization_id, lock = begin_inband_restart(
        actor=actor,
        reason=reason,
        home=home,
    )
    lock.release()
    return authorization_id
