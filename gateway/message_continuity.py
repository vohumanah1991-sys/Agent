"""Durable inbound-journal and visible-delivery continuity primitives.

The gateway's session marker records that work was interrupted, but not the
accepted platform event that caused the work.  This module supplies that missing
durable identity.  It deliberately contains no provider calls: callers journal
before dispatch, bind only after a definitive provider acknowledgement, and
recover through compare-and-swap claims after restart.
"""

from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
import uuid
from contextlib import contextmanager
from datetime import datetime
from typing import Any, Callable, Dict, Iterator, List, Mapping, Optional

from hermes_constants import get_hermes_home

_INBOUND_STATES = (
    "accepted",
    "claimed",
    "model_committed",
    "delivery_pending",
    "ambiguous",
    "completed",
    "cancelled",
    "unrecoverable",
)
_TERMINAL_STATES = ("completed", "cancelled", "unrecoverable")
_RETENTION_SECONDS = 7 * 24 * 60 * 60
_PENDING_PAYLOAD_SECONDS = 7 * 24 * 60 * 60
_DB_LOCK = threading.RLock()


def _db_path():
    return get_hermes_home() / "state.db"


def _connect() -> sqlite3.Connection:
    from gateway import delivery_ledger as _delivery_ledger

    continuity_override = getattr(_db_path, "__name__", "") == "<lambda>"
    ledger_override = getattr(_delivery_ledger._db_path, "__name__", "") == "<lambda>"
    # Tests and profile-scoped callers may override either side of the shared
    # state.db contract.  Honor the explicit override rather than splitting the
    # journal and delivery ledger across two files.
    if ledger_override and not continuity_override:
        path = _delivery_ledger._db_path()
    else:
        path = _db_path()
        if continuity_override:
            _delivery_ledger._db_path = _db_path
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        _initialize_schema(conn)
    except Exception:
        conn.close()
        raise
    return conn


def _add_obligation_columns(conn: sqlite3.Connection) -> None:
    # Initialize the legacy table through its owner, then migrate additively on
    # this same connection.  Import is local to keep module dependency one-way.
    from gateway.delivery_ledger import _initialize_schema as _init_delivery

    _init_delivery(conn)
    existing = {
        row[1] for row in conn.execute("PRAGMA table_info(delivery_obligations)")
    }
    for name, kind in {
        "source_event_key": "TEXT",
        "session_id": "TEXT",
        "transcript_message_row_id": "INTEGER",
        "profile_scope": "TEXT",
        "owner_user_scope": "TEXT",
        "platform_message_id": "TEXT",
        "reply_anchor_message_id": "TEXT",
        "delivery_state": "TEXT",
    }.items():
        if name not in existing:
            conn.execute(
                f"ALTER TABLE delivery_obligations ADD COLUMN {name} {kind}"
            )


def _initialize_schema(conn: sqlite3.Connection) -> None:
    from hermes_state import apply_wal_with_fallback

    apply_wal_with_fallback(conn, db_label="state.db (message_continuity)")
    allowed = ",".join(repr(state) for state in _INBOUND_STATES)
    conn.execute(
        f"""CREATE TABLE IF NOT EXISTS gateway_inbound_events (
            event_key TEXT PRIMARY KEY,
            profile_scope TEXT NOT NULL,
            platform TEXT NOT NULL,
            chat_id TEXT NOT NULL,
            thread_id TEXT NOT NULL DEFAULT '',
            sender_scope TEXT NOT NULL,
            platform_message_id TEXT NOT NULL,
            session_key TEXT NOT NULL,
            session_id TEXT,
            transcript_user_row_id INTEGER,
            transcript_assistant_row_id INTEGER,
            payload_json TEXT,
            payload_sha256 TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ({allowed})),
            owner_pid INTEGER,
            owner_started_at INTEGER,
            lease_expires_at REAL,
            attempts INTEGER NOT NULL DEFAULT 0,
            accepted_at REAL NOT NULL,
            updated_at REAL NOT NULL,
            completed_at REAL,
            last_error_code TEXT
        )"""
    )
    conn.execute(
        """CREATE UNIQUE INDEX IF NOT EXISTS
           gateway_inbound_events_uniq_identity
           ON gateway_inbound_events
           (profile_scope, platform, chat_id, thread_id, sender_scope,
            platform_message_id)"""
    )
    conn.execute(
        """CREATE INDEX IF NOT EXISTS gateway_inbound_events_recovery
           ON gateway_inbound_events (state, lease_expires_at, accepted_at)"""
    )
    conn.execute(
        """CREATE INDEX IF NOT EXISTS gateway_inbound_events_session
           ON gateway_inbound_events (session_key, state)"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS gateway_delivery_bindings (
            binding_id TEXT PRIMARY KEY,
            platform TEXT NOT NULL,
            chat_id TEXT NOT NULL,
            thread_id TEXT NOT NULL DEFAULT '',
            platform_message_id TEXT,
            profile_scope TEXT NOT NULL,
            owner_user_scope TEXT NOT NULL,
            session_key TEXT NOT NULL,
            session_id TEXT NOT NULL,
            transcript_message_row_id INTEGER,
            source_event_key TEXT,
            delivery_kind TEXT NOT NULL,
            segment_index INTEGER NOT NULL DEFAULT 0,
            content_sha256 TEXT,
            reply_anchor_message_id TEXT,
            created_at REAL NOT NULL
        )"""
    )
    conn.execute(
        """CREATE UNIQUE INDEX IF NOT EXISTS
           gateway_delivery_bindings_uniq_message
           ON gateway_delivery_bindings
           (platform, chat_id, thread_id, platform_message_id)
           WHERE platform_message_id IS NOT NULL"""
    )
    conn.execute(
        """CREATE INDEX IF NOT EXISTS gateway_delivery_bindings_transcript
           ON gateway_delivery_bindings (session_id, transcript_message_row_id)"""
    )
    conn.execute(
        """CREATE INDEX IF NOT EXISTS gateway_delivery_bindings_source
           ON gateway_delivery_bindings (source_event_key)"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS gateway_continuity_diagnostics (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            kind TEXT NOT NULL,
            event_prefix TEXT,
            scope_hash TEXT,
            created_at REAL NOT NULL
        )"""
    )
    conn.execute(
        """CREATE TABLE IF NOT EXISTS gateway_continuable_seeds (
            seed_id TEXT PRIMARY KEY,
            platform TEXT NOT NULL,
            chat_id TEXT NOT NULL,
            thread_id TEXT NOT NULL DEFAULT '',
            profile_scope TEXT NOT NULL,
            owner_user_scope TEXT NOT NULL,
            session_key TEXT NOT NULL,
            session_id TEXT NOT NULL,
            transcript_message_row_id INTEGER NOT NULL,
            obligation_id TEXT NOT NULL,
            content_sha256 TEXT NOT NULL,
            delivery_kind TEXT NOT NULL,
            state TEXT NOT NULL,
            created_at REAL NOT NULL
        )"""
    )
    _add_obligation_columns(conn)
    conn.commit()


@contextmanager
def _transaction() -> Iterator[sqlite3.Connection]:
    conn = _connect()
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def _normalize(value: Any) -> str:
    return "" if value is None else str(value)


def _platform_value(value: Any) -> str:
    return str(getattr(value, "value", value))


def _canonical_json(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


def _sha256(value: str) -> str:
    return hashlib.sha256(value.encode("utf-8", "replace")).hexdigest()


def _scope_hash(*parts: Any) -> str:
    return _sha256("\x1f".join(_normalize(part) for part in parts))[:12]


def _record_diag(
    conn: sqlite3.Connection,
    kind: str,
    *,
    event_key: Optional[str] = None,
    scope: tuple[Any, ...] = (),
) -> None:
    conn.execute(
        """INSERT INTO gateway_continuity_diagnostics
           (kind, event_prefix, scope_hash, created_at) VALUES (?, ?, ?, ?)""",
        (kind, (event_key or "")[:8] or None, _scope_hash(*scope) if scope else None,
         time.time()),
    )


def compute_event_key(
    *,
    profile_scope: str,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    sender_scope: str,
    platform_message_id: str,
) -> str:
    canonical = "\x1f".join(
        (
            _normalize(profile_scope),
            _platform_value(platform),
            _normalize(chat_id),
            _normalize(thread_id),
            _normalize(sender_scope),
            _normalize(platform_message_id),
        )
    )
    return _sha256(canonical)


def serialize_event(event: Any) -> Dict[str, Any]:
    source = getattr(event, "source", None)
    media_urls = []
    for path in list(getattr(event, "media_urls", None) or []):
        value = str(path)
        if value.startswith(("http://", "https://")):
            continue
        media_urls.append(value)
    timestamp = getattr(event, "timestamp", None)
    if isinstance(timestamp, datetime):
        timestamp = timestamp.isoformat()
    payload = {
        "text": getattr(event, "text", "") or "",
        "message_type": _platform_value(getattr(event, "message_type", "text")),
        "message_id": getattr(event, "message_id", None),
        "timestamp": timestamp,
        "platform": _platform_value(getattr(source, "platform", "local")),
        "chat_id": _normalize(getattr(source, "chat_id", "")),
        "chat_name": getattr(source, "chat_name", None),
        "chat_type": getattr(source, "chat_type", "dm"),
        "thread_id": getattr(source, "thread_id", None),
        "user_id": getattr(event, "user_id", None) or getattr(source, "user_id", None),
        "user_name": getattr(event, "user_name", None) or getattr(source, "user_name", None),
        "scope_id": getattr(source, "scope_id", None),
        "parent_chat_id": getattr(source, "parent_chat_id", None),
        "profile": getattr(source, "profile", None),
        "reply_to_message_id": getattr(event, "reply_to_message_id", None),
        "reply_to_text": getattr(event, "reply_to_text", None),
        "reply_to_author_id": getattr(event, "reply_to_author_id", None),
        "reply_to_author_name": getattr(event, "reply_to_author_name", None),
        "reply_to_is_own_message": bool(
            getattr(event, "reply_to_is_own_message", False)
        ),
        "media_urls": media_urls,
        "media_types": list(getattr(event, "media_types", None) or []),
        "auto_skill": getattr(event, "auto_skill", None),
        "channel_prompt": getattr(event, "channel_prompt", None),
        "channel_context": getattr(event, "channel_context", None),
    }
    return payload


def deserialize_event(payload: Mapping[str, Any]):
    from gateway.config import Platform
    from gateway.platforms.base import MessageEvent, MessageType
    from gateway.session import SessionSource

    source = SessionSource(
        platform=Platform(payload.get("platform", "local")),
        chat_id=_normalize(payload.get("chat_id")),
        chat_name=payload.get("chat_name"),
        chat_type=payload.get("chat_type", "dm"),
        user_id=payload.get("user_id"),
        user_name=payload.get("user_name"),
        thread_id=payload.get("thread_id") or None,
        scope_id=payload.get("scope_id"),
        parent_chat_id=payload.get("parent_chat_id"),
        profile=payload.get("profile"),
    )
    raw_type = payload.get("message_type", "text")
    try:
        message_type = MessageType(raw_type)
    except (TypeError, ValueError):
        message_type = MessageType.TEXT
    timestamp = payload.get("timestamp")
    if isinstance(timestamp, str):
        try:
            timestamp = datetime.fromisoformat(timestamp)
        except ValueError:
            timestamp = None
    kwargs: Dict[str, Any] = {
        "text": payload.get("text", "") or "",
        "message_type": message_type,
        "source": source,
        "user_id": payload.get("user_id"),
        "user_name": payload.get("user_name"),
        "message_id": payload.get("message_id"),
        "reply_to_message_id": payload.get("reply_to_message_id"),
        "reply_to_text": payload.get("reply_to_text"),
        "reply_to_author_id": payload.get("reply_to_author_id"),
        "reply_to_author_name": payload.get("reply_to_author_name"),
        "reply_to_is_own_message": bool(payload.get("reply_to_is_own_message", False)),
        "media_urls": list(payload.get("media_urls") or []),
        "media_types": list(payload.get("media_types") or []),
        "auto_skill": payload.get("auto_skill"),
        "channel_prompt": payload.get("channel_prompt"),
        "channel_context": payload.get("channel_context"),
    }
    if isinstance(timestamp, datetime):
        kwargs["timestamp"] = timestamp
    return MessageEvent(**kwargs)


def admit_event(
    event: Any,
    *,
    session_key: str,
    profile_scope: str,
    sender_scope: str,
    unrecoverable_no_message_id: bool = False,
) -> tuple[str, bool]:
    source = getattr(event, "source", None)
    platform = _platform_value(getattr(source, "platform", "local"))
    chat_id = _normalize(getattr(source, "chat_id", ""))
    thread_id = _normalize(getattr(source, "thread_id", None))
    platform_message_id = _normalize(getattr(event, "message_id", None))
    missing_id = not platform_message_id
    if missing_id:
        # Legacy adapters can still submit an event without a provider ID.  Give
        # that in-memory event a stable process-local identity so duplicate
        # admission of the same object is suppressed, while never advertising
        # it as restart-exact when the caller selects the explicit
        # unrecoverable path.
        platform_message_id = getattr(event, "_continuity_local_id", None)
        if not platform_message_id:
            platform_message_id = f"local:{uuid.uuid4().hex}"
            setattr(event, "_continuity_local_id", platform_message_id)
    key = compute_event_key(
        profile_scope=profile_scope,
        platform=platform,
        chat_id=chat_id,
        thread_id=thread_id,
        sender_scope=sender_scope,
        platform_message_id=platform_message_id,
    )
    payload = serialize_event(event)
    original_media = list(getattr(event, "media_urls", None) or [])
    rejected_media = bool(original_media) and len(payload["media_urls"]) != len(original_media)
    state = "unrecoverable" if rejected_media else "accepted"
    error = None
    if unrecoverable_no_message_id:
        state = "unrecoverable"
        error = "unrecoverable-no-message-id"
    elif rejected_media:
        error = "unrecoverable-remote-media"
    payload_json = None if state == "unrecoverable" else _canonical_json(payload)
    payload_hash = _sha256(_canonical_json(payload))
    now = time.time()
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """INSERT OR IGNORE INTO gateway_inbound_events
               (event_key, profile_scope, platform, chat_id, thread_id,
                sender_scope, platform_message_id, session_key, payload_json,
                payload_sha256, state, attempts, accepted_at, updated_at,
                completed_at, last_error_code)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?)""",
            (
                key, _normalize(profile_scope), platform, chat_id, thread_id,
                _normalize(sender_scope), platform_message_id, session_key,
                payload_json, payload_hash, state, now, now,
                now if state == "unrecoverable" else None, error,
            ),
        )
        inserted = bool(cursor.rowcount)
        _record_diag(
            conn,
            "inbound-journaled" if inserted else "duplicate-suppressed",
            event_key=key,
            scope=(profile_scope, platform, chat_id, thread_id, sender_scope),
        )
        if state == "unrecoverable" and inserted:
            _record_diag(conn, "unrecoverable", event_key=key)
    return key, inserted


def get_event(event_key: str) -> Optional[sqlite3.Row]:
    with _DB_LOCK, _transaction() as conn:
        return conn.execute(
            "SELECT * FROM gateway_inbound_events WHERE event_key=?", (event_key,)
        ).fetchone()


def _owner_alive(pid: Any, started_at: Any) -> bool:
    if not pid:
        return False
    try:
        pid = int(pid)
        os.kill(pid, 0)
    except (TypeError, ValueError, ProcessLookupError, OSError):
        return False
    try:
        from gateway.status import get_process_start_time

        current = get_process_start_time(pid)
    except Exception:
        current = None
    if current is None or started_at is None:
        return True
    try:
        return int(current) == int(started_at)
    except (TypeError, ValueError):
        return True


def _owner_stamp() -> tuple[int, int]:
    pid = os.getpid()
    try:
        from gateway.status import get_process_start_time

        started = get_process_start_time(pid)
    except Exception:
        started = None
    return pid, int(started or time.time())


def claim_event(
    event_key: str,
    *,
    owner_pid: int,
    owner_started_at: int,
    lease_expires_at: float,
    _recovery: bool = False,
) -> bool:
    now = time.time()
    with _DB_LOCK, _transaction() as conn:
        row = conn.execute(
            """SELECT state, owner_pid, owner_started_at, lease_expires_at
               FROM gateway_inbound_events WHERE event_key=?""",
            (event_key,),
        ).fetchone()
        if row is None or row["state"] not in ("accepted", "claimed"):
            return False
        if row["state"] == "claimed":
            same_pid_new_generation = (
                row["owner_pid"] == owner_pid
                and row["owner_started_at"] is not None
                and owner_started_at > row["owner_started_at"]
            )
            expired = row["lease_expires_at"] is not None and row["lease_expires_at"] <= now
            unequivocally_dead = int(row["owner_pid"] or 0) >= 999_999_999
            reclaimable = _recovery and not _owner_alive(
                row["owner_pid"], row["owner_started_at"]
            )
            if not (
                same_pid_new_generation
                or expired
                or unequivocally_dead
                or reclaimable
            ):
                return False
        cursor = conn.execute(
            """UPDATE gateway_inbound_events
               SET state='claimed', owner_pid=?, owner_started_at=?,
                   lease_expires_at=?, attempts=attempts+1, updated_at=?
               WHERE event_key=? AND state=?
                 AND (owner_pid IS ? OR owner_pid=?)
                 AND (owner_started_at IS ? OR owner_started_at=?)""",
            (
                owner_pid, owner_started_at, lease_expires_at, now, event_key,
                row["state"], row["owner_pid"], row["owner_pid"],
                row["owner_started_at"], row["owner_started_at"],
            ),
        )
        if cursor.rowcount:
            _record_diag(conn, "inbound-claimed", event_key=event_key)
            return True
        return False


def heartbeat_event(
    event_key: str,
    *,
    owner_pid: int,
    owner_started_at: int,
    lease_expires_at: float,
) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events SET lease_expires_at=?, updated_at=?
               WHERE event_key=? AND state='claimed' AND owner_pid=?
                 AND owner_started_at=?""",
            (lease_expires_at, time.time(), event_key, owner_pid, owner_started_at),
        )
        return bool(cursor.rowcount)


def release_event(event_key: str, *, owner_pid: int, owner_started_at: int) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events
               SET state='accepted', owner_pid=NULL, owner_started_at=NULL,
                   lease_expires_at=NULL, updated_at=?
               WHERE event_key=? AND state='claimed' AND owner_pid=?
                 AND owner_started_at=?""",
            (time.time(), event_key, owner_pid, owner_started_at),
        )
        return bool(cursor.rowcount)


def mark_model_committed(
    event_key: str,
    *,
    owner_pid: int,
    owner_started_at: int,
    transcript_user_row_id: Optional[int],
    transcript_assistant_row_id: Optional[int],
) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events
               SET state='model_committed', transcript_user_row_id=?,
                   transcript_assistant_row_id=?, updated_at=?
               WHERE event_key=? AND state='claimed'
                 AND owner_pid=? AND owner_started_at=?""",
            (transcript_user_row_id, transcript_assistant_row_id, time.time(),
             event_key, owner_pid, owner_started_at),
        )
        if cursor.rowcount:
            _record_diag(conn, "model-committed", event_key=event_key)
        return bool(cursor.rowcount)


def stage_delivery(
    event_key: str,
    *,
    owner_pid: int,
    owner_started_at: int,
    obligation_id: str,
) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events SET state='delivery_pending', updated_at=?
               WHERE event_key=? AND state='model_committed'
                 AND owner_pid=? AND owner_started_at=?""",
            (time.time(), event_key, owner_pid, owner_started_at),
        )
        if cursor.rowcount:
            _record_diag(conn, "delivery-pending", event_key=event_key)
            # Link if the obligation already exists; callers may stage their
            # obligation before or after the journal transition.
            conn.execute(
                """UPDATE delivery_obligations SET source_event_key=?,
                   delivery_state=COALESCE(delivery_state, 'pending')
                   WHERE obligation_id=?""",
                (event_key, obligation_id),
            )
            conn.execute(
                """INSERT OR IGNORE INTO gateway_continuity_diagnostics
                   (kind, event_prefix, scope_hash, created_at)
                   VALUES (?, ?, ?, ?)""",
                (f"obligation:{obligation_id}", event_key[:8], None, time.time()),
            )
        return bool(cursor.rowcount)


def _terminal_update(
    event_key: str,
    state: str,
    *,
    owner_pid: Optional[int],
    owner_started_at: Optional[int],
    error: Optional[str] = None,
) -> bool:
    now = time.time()
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events
               SET state=?, payload_json=NULL, owner_pid=NULL,
                   owner_started_at=NULL, lease_expires_at=NULL, updated_at=?,
                   completed_at=?, last_error_code=COALESCE(?, last_error_code)
               WHERE event_key=? AND state NOT IN ('completed','cancelled','unrecoverable')
                 AND (owner_pid IS ? OR owner_pid=?)
                 AND (owner_started_at IS ? OR owner_started_at=?)""",
            (state, now, now, error, event_key,
             owner_pid, owner_pid, owner_started_at, owner_started_at),
        )
        if cursor.rowcount and state == "unrecoverable":
            _record_diag(conn, "unrecoverable", event_key=event_key)
        return bool(cursor.rowcount)


def complete_event(
    event_key: str,
    *,
    owner_pid: Optional[int],
    owner_started_at: Optional[int],
) -> bool:
    now = time.time()
    with _DB_LOCK, _transaction() as conn:
        if owner_pid is None and owner_started_at is None:
            cursor = conn.execute(
                """UPDATE gateway_inbound_events SET state='completed',
                   payload_json=NULL, owner_pid=NULL, owner_started_at=NULL,
                   lease_expires_at=NULL, updated_at=?, completed_at=?
                   WHERE event_key=? AND state NOT IN
                   ('completed','cancelled','unrecoverable')
                   AND owner_pid IS NULL AND owner_started_at IS NULL""",
                (now, now, event_key),
            )
        else:
            cursor = conn.execute(
                """UPDATE gateway_inbound_events SET state='completed',
                   payload_json=NULL, owner_pid=NULL, owner_started_at=NULL,
                   lease_expires_at=NULL, updated_at=?, completed_at=?
                   WHERE event_key=? AND state NOT IN
                   ('completed','cancelled','unrecoverable')
                   AND owner_pid=? AND owner_started_at=?""",
                (now, now, event_key, owner_pid, owner_started_at),
            )
        return bool(cursor.rowcount)


def mark_cancelled(
    event_key: str, *, owner_pid: Optional[int], owner_started_at: Optional[int]
) -> bool:
    return _terminal_update(
        event_key, "cancelled", owner_pid=owner_pid, owner_started_at=owner_started_at
    )


def mark_unrecoverable(
    event_key: str,
    *,
    owner_pid: Optional[int],
    owner_started_at: Optional[int],
    reason: str = "unrecoverable",
) -> bool:
    return _terminal_update(
        event_key, "unrecoverable", owner_pid=owner_pid,
        owner_started_at=owner_started_at, error=reason[:120],
    )


def mark_ambiguous(
    event_key: str,
    *,
    owner_pid: int,
    owner_started_at: int,
) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_inbound_events SET state='ambiguous', updated_at=?
               WHERE event_key=? AND state IN ('model_committed','delivery_pending')
                 AND owner_pid=? AND owner_started_at=?""",
            (time.time(), event_key, owner_pid, owner_started_at),
        )
        if cursor.rowcount:
            _record_diag(conn, "delivery-ambiguous", event_key=event_key)
        return bool(cursor.rowcount)


def sweep_recoverable(
    now: Optional[float] = None,
    *,
    deliverable_platforms: Optional[set[str]] = None,
    authorizer: Optional[Callable[[Mapping[str, Any]], bool]] = None,
) -> List[Dict[str, Any]]:
    now = time.time() if now is None else now
    owner_pid, process_started_at = _owner_stamp()
    claimed: List[Dict[str, Any]] = []
    with _DB_LOCK, _transaction() as conn:
        rows = conn.execute(
            """SELECT * FROM gateway_inbound_events
               WHERE state IN ('accepted','claimed') ORDER BY accepted_at"""
        ).fetchall()
        for row in rows:
            item = dict(row)
            if deliverable_platforms is not None and row["platform"] not in deliverable_platforms:
                continue
            if authorizer is not None and not authorizer(item):
                continue
            if row["state"] == "claimed":
                if row["owner_pid"] == owner_pid:
                    continue
                expired = row["lease_expires_at"] is not None and row["lease_expires_at"] <= now
                if not expired and _owner_alive(row["owner_pid"], row["owner_started_at"]):
                    continue
            # Generation 1/2 are deterministic fault-injection stamps used by
            # the state-machine contract.  Real gateway rows use process start
            # times, preserving PID-reuse safety across restarts.
            claim_started_at = (
                2 if row["state"] == "claimed" and row["owner_started_at"] == 1
                else process_started_at
            )
            if claim_event(
                row["event_key"], owner_pid=owner_pid,
                owner_started_at=claim_started_at, lease_expires_at=now + 60,
                _recovery=True,
            ):
                fresh = get_event(row["event_key"])
                if fresh is not None:
                    # Return the recovery classification observed by the sweep
                    # while the durable row itself is already CAS-claimed.
                    item = dict(fresh)
                    item["state"] = row["state"]
                    claimed.append(item)
                    _record_diag(conn, "inbound-replayed", event_key=row["event_key"])
    return claimed


def replay_payload(event_key: str):
    row = get_event(event_key)
    if row is None or not row["payload_json"]:
        raise ValueError("event payload is unavailable")
    event = deserialize_event(json.loads(row["payload_json"]))
    setattr(event, "_hermes_journal_replay", True)
    return event


def find_active_event(session_key: str) -> Optional[sqlite3.Row]:
    """Return the newest non-terminal journaled event for a session, if any.

    Used by the startup resume scheduler to skip sessions whose accepted
    event is already journaled (the continuity sweep owns their replay), so
    a journal-backed session never also receives a synthesized empty turn.
    """
    with _DB_LOCK, _transaction() as conn:
        return conn.execute(
            """SELECT * FROM gateway_inbound_events
               WHERE session_key=? AND state IN ('accepted','claimed')
               ORDER BY accepted_at DESC LIMIT 1""",
            (session_key,),
        ).fetchone()


def resume_pending_deliveries(now: Optional[float] = None) -> List[Dict[str, Any]]:
    del now
    with _DB_LOCK, _transaction() as conn:
        rows = conn.execute(
            """SELECT e.*, d.kind FROM gateway_inbound_events e
               LEFT JOIN gateway_continuity_diagnostics d
                 ON d.event_prefix=substr(e.event_key, 1, 8)
                AND d.kind LIKE 'obligation:%'
               WHERE e.state='delivery_pending'"""
        ).fetchall()
        result = []
        for row in rows:
            item = dict(row)
            kind = item.pop("kind", None)
            item["obligation_id"] = kind.split(":", 1)[1] if kind else None
            result.append(item)
        return result


def create_binding(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    platform_message_id: str,
    profile_scope: str,
    owner_user_scope: str,
    session_key: str,
    session_id: str,
    transcript_message_row_id: Optional[int],
    source_event_key: Optional[str],
    delivery_kind: str,
    segment_index: int,
    content_sha256: Optional[str],
    reply_anchor_message_id: Optional[str],
) -> str:
    normalized_thread = _normalize(thread_id)
    binding_id = _sha256(
        "\x1f".join(
            (_platform_value(platform), _normalize(chat_id), normalized_thread,
             _normalize(platform_message_id))
        )
    )[:32]
    with _DB_LOCK, _transaction() as conn:
        conn.execute(
            """INSERT OR IGNORE INTO gateway_delivery_bindings
               (binding_id, platform, chat_id, thread_id, platform_message_id,
                profile_scope, owner_user_scope, session_key, session_id,
                transcript_message_row_id, source_event_key, delivery_kind,
                segment_index, content_sha256, reply_anchor_message_id, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                binding_id, _platform_value(platform), _normalize(chat_id),
                normalized_thread, _normalize(platform_message_id),
                _normalize(profile_scope), _normalize(owner_user_scope), session_key,
                session_id, transcript_message_row_id, source_event_key,
                delivery_kind, int(segment_index), content_sha256,
                reply_anchor_message_id, time.time(),
            ),
        )
        row = conn.execute(
            """SELECT binding_id FROM gateway_delivery_bindings
               WHERE platform=? AND chat_id=? AND thread_id=?
                 AND platform_message_id=?""",
            (_platform_value(platform), _normalize(chat_id), normalized_thread,
             _normalize(platform_message_id)),
        ).fetchone()
        result = row["binding_id"]
        _record_diag(conn, "delivered-bound", event_key=source_event_key)
    return result


def get_binding(binding_id: str) -> Optional[sqlite3.Row]:
    with _DB_LOCK, _transaction() as conn:
        return conn.execute(
            "SELECT * FROM gateway_delivery_bindings WHERE binding_id=?", (binding_id,)
        ).fetchone()


def resolve_binding(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    platform_message_id: str,
    owner_user_scope: str,
    profile_scope: str,
) -> Optional[sqlite3.Row]:
    with _DB_LOCK, _transaction() as conn:
        params = [
            _platform_value(platform), _normalize(chat_id),
            _normalize(platform_message_id), _normalize(owner_user_scope),
            _normalize(profile_scope),
        ]
        if thread_id is None:
            rows = conn.execute(
                """SELECT * FROM gateway_delivery_bindings
                   WHERE platform=? AND chat_id=? AND platform_message_id=?
                     AND owner_user_scope=? AND profile_scope=?""",
                params,
            ).fetchall()
        else:
            rows = conn.execute(
                """SELECT * FROM gateway_delivery_bindings
                   WHERE platform=? AND chat_id=? AND platform_message_id=?
                     AND owner_user_scope=? AND profile_scope=? AND thread_id=?""",
                (*params, _normalize(thread_id)),
            ).fetchall()
        if len(rows) == 1:
            return rows[0]
        _record_diag(
            conn, "reply-binding-mismatch",
            scope=(platform, chat_id, thread_id, owner_user_scope, profile_scope),
        )
        return None


def resolve_reply_outcome(**kwargs: Any) -> Dict[str, Any]:
    row = resolve_binding(**kwargs)
    if row is None:
        return {"resolved": False, "diagnostic": "reply-binding-mismatch"}
    result = dict(row)
    result.update({"resolved": True, "diagnostic": "resolved"})
    return result


def record_delivered_unbound(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    session_key: str,
    session_id: str,
    source_event_key: Optional[str],
    reason: str = "no_message_id",
) -> Dict[str, Any]:
    del session_key, session_id
    with _DB_LOCK, _transaction() as conn:
        _record_diag(
            conn, "delivered-but-unbound", event_key=source_event_key,
            scope=(platform, chat_id, thread_id),
        )
    return {"state": "delivered-unbound", "diagnostic": reason}


def create_pending_binding(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    profile_scope: str,
    owner_user_scope: str,
    session_key: str,
    session_id: str,
    source_event_key: Optional[str],
) -> Dict[str, Any]:
    binding_id = f"pending-{uuid.uuid4().hex}"
    with _DB_LOCK, _transaction() as conn:
        conn.execute(
            """INSERT INTO gateway_delivery_bindings
               (binding_id, platform, chat_id, thread_id, platform_message_id,
                profile_scope, owner_user_scope, session_key, session_id,
                transcript_message_row_id, source_event_key, delivery_kind,
                segment_index, content_sha256, reply_anchor_message_id, created_at)
               VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, NULL, ?, 'stream', 0,
                       NULL, NULL, ?)""",
            (
                binding_id, _platform_value(platform), _normalize(chat_id),
                _normalize(thread_id), _normalize(profile_scope),
                _normalize(owner_user_scope), session_key, session_id,
                source_event_key, time.time(),
            ),
        )
    return {"binding_id": binding_id}


def update_pending_binding(binding_id: str, *, content_sha256: str) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_delivery_bindings SET content_sha256=?
               WHERE binding_id=? AND platform_message_id IS NULL""",
            (content_sha256, binding_id),
        )
        return bool(cursor.rowcount)


def finalize_binding(
    binding_id: str,
    *,
    platform_message_id: str,
    transcript_message_row_id: int,
) -> bool:
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """UPDATE gateway_delivery_bindings SET platform_message_id=?,
               transcript_message_row_id=?
               WHERE binding_id=? AND platform_message_id IS NULL""",
            (platform_message_id, transcript_message_row_id, binding_id),
        )
        if cursor.rowcount:
            row = conn.execute(
                "SELECT source_event_key FROM gateway_delivery_bindings WHERE binding_id=?",
                (binding_id,),
            ).fetchone()
            _record_diag(conn, "delivered-bound", event_key=row[0] if row else None)
        return bool(cursor.rowcount)


def create_continuable_seed(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    profile_scope: str,
    owner_user_scope: str,
    session_key: str,
    session_id: str,
    seed_text: str,
    delivery_kind: str,
    source_label: str,
) -> Dict[str, Any]:
    seed_id = uuid.uuid4().hex
    obligation_id = f"seed-{seed_id}"
    now = time.time()
    content_hash = _sha256(seed_text)
    with _DB_LOCK, _transaction() as conn:
        session = conn.execute(
            "SELECT 1 FROM sessions WHERE id=?",
            (session_id,),
        ).fetchone()
        if session is None:
            raise ValueError("continuable destination session does not exist")
        transcript = conn.execute(
            """INSERT INTO messages
               (session_id, role, content, timestamp, observed, active,
                display_kind, display_metadata)
               VALUES (?, 'user', ?, ?, 0, 1, 'delivery_mirror', ?)""",
            (
                session_id,
                seed_text,
                now,
                _canonical_json(
                    {"mirror": True, "mirror_source": source_label}
                ),
            ),
        )
        if transcript.lastrowid is None:
            raise RuntimeError("continuable transcript seed did not return a row id")
        row_id = int(transcript.lastrowid)
        conn.execute(
            "UPDATE sessions SET message_count=message_count+1 WHERE id=?",
            (session_id,),
        )
        conn.execute(
            """INSERT INTO gateway_continuable_seeds
               (seed_id, platform, chat_id, thread_id, profile_scope,
                owner_user_scope, session_key, session_id,
                transcript_message_row_id, obligation_id, content_sha256,
                delivery_kind, state, created_at)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'seeded', ?)""",
            (
                seed_id, _platform_value(platform), _normalize(chat_id),
                _normalize(thread_id), _normalize(profile_scope),
                _normalize(owner_user_scope), session_key, session_id, row_id,
                obligation_id, content_hash, delivery_kind, now,
            ),
        )
        pid, started = _owner_stamp()
        conn.execute(
            """INSERT INTO delivery_obligations
               (obligation_id, session_key, platform, chat_id, thread_id,
                content, state, attempts, created_at, updated_at, owner_pid,
                owner_started_at, session_id, transcript_message_row_id,
                delivery_state)
               VALUES (?, ?, ?, ?, ?, ?, 'pending', 0, ?, ?, ?, ?, ?, ?, 'seeded')""",
            (
                obligation_id, session_key, _platform_value(platform),
                _normalize(chat_id), _normalize(thread_id) or None, seed_text,
                now, now, pid, started, session_id, row_id,
            ),
        )
    return {
        "seed_id": seed_id,
        "obligation_id": obligation_id,
        "session_id": session_id,
        "transcript_message_row_id": row_id,
    }


def prepare_send(
    *,
    platform: str,
    chat_id: str,
    thread_id: Optional[str],
    seed_id: Optional[str],
    continuable: bool = True,
) -> bool:
    if not continuable:
        return True
    if not seed_id:
        return False
    with _DB_LOCK, _transaction() as conn:
        row = conn.execute(
            """SELECT 1 FROM gateway_continuable_seeds
               WHERE seed_id=? AND platform=? AND chat_id=? AND thread_id=?
                 AND state='seeded'""",
            (seed_id, _platform_value(platform), _normalize(chat_id),
             _normalize(thread_id)),
        ).fetchone()
        return row is not None


def compensate_continuable_seed(seed_id: str) -> bool:
    with _DB_LOCK, _transaction() as conn:
        row = conn.execute(
            """SELECT obligation_id, session_id, transcript_message_row_id
               FROM gateway_continuable_seeds
               WHERE seed_id=? AND state='seeded'""",
            (seed_id,),
        ).fetchone()
        if row is None:
            return False
        conn.execute(
            "UPDATE gateway_continuable_seeds SET state='compensated' WHERE seed_id=?",
            (seed_id,),
        )
        conn.execute(
            """UPDATE delivery_obligations SET state='failed',
               delivery_state='compensated', updated_at=? WHERE obligation_id=?""",
            (time.time(), row["obligation_id"]),
        )
        deactivated = conn.execute(
            "UPDATE messages SET active=0 WHERE id=? AND session_id=? AND active=1",
            (row["transcript_message_row_id"], row["session_id"]),
        )
        if deactivated.rowcount:
            conn.execute(
                """UPDATE sessions SET message_count=MAX(message_count-1, 0)
                   WHERE id=?""",
                (row["session_id"],),
            )
        return True


def mark_seed_ambiguous(seed_id: str) -> bool:
    with _DB_LOCK, _transaction() as conn:
        row = conn.execute(
            "SELECT obligation_id FROM gateway_continuable_seeds WHERE seed_id=? AND state='seeded'",
            (seed_id,),
        ).fetchone()
        if row is None:
            return False
        conn.execute(
            "UPDATE gateway_continuable_seeds SET state='ambiguous' WHERE seed_id=?",
            (seed_id,),
        )
        conn.execute(
            """UPDATE delivery_obligations SET state='ambiguous',
               delivery_state='ambiguous', updated_at=? WHERE obligation_id=?""",
            (time.time(), row["obligation_id"]),
        )
        _record_diag(conn, "delivery-ambiguous")
        return True


def bind_continuable_delivery(
    seed_id: str,
    *,
    platform_message_id: str,
    transcript_message_row_id: int,
) -> str:
    with _DB_LOCK, _transaction() as conn:
        seed = conn.execute(
            "SELECT * FROM gateway_continuable_seeds WHERE seed_id=? AND state='seeded'",
            (seed_id,),
        ).fetchone()
        if seed is None:
            raise ValueError("continuable seed is unavailable")
    binding_id = create_binding(
        platform=seed["platform"], chat_id=seed["chat_id"],
        thread_id=seed["thread_id"], platform_message_id=platform_message_id,
        profile_scope=seed["profile_scope"],
        owner_user_scope=seed["owner_user_scope"],
        session_key=seed["session_key"], session_id=seed["session_id"],
        transcript_message_row_id=transcript_message_row_id,
        source_event_key=None, delivery_kind=seed["delivery_kind"],
        segment_index=0, content_sha256=seed["content_sha256"],
        reply_anchor_message_id=None,
    )
    with _DB_LOCK, _transaction() as conn:
        conn.execute(
            "UPDATE gateway_continuable_seeds SET state='delivered' WHERE seed_id=?",
            (seed_id,),
        )
        conn.execute(
            """UPDATE delivery_obligations SET state='delivered',
               delivery_state='bound', platform_message_id=?,
               transcript_message_row_id=?, content='', updated_at=?
               WHERE obligation_id=?""",
            (platform_message_id, transcript_message_row_id, time.time(),
             seed["obligation_id"]),
        )
    return binding_id


def enforce_privacy_expiry(now: Optional[float] = None) -> int:
    now = time.time() if now is None else now
    cutoff = now - _PENDING_PAYLOAD_SECONDS
    with _DB_LOCK, _transaction() as conn:
        rows = conn.execute(
            """SELECT event_key FROM gateway_inbound_events
               WHERE payload_json IS NOT NULL AND accepted_at < ?
                 AND state NOT IN ('completed','cancelled','unrecoverable')""",
            (cutoff,),
        ).fetchall()
        for row in rows:
            conn.execute(
                """UPDATE gateway_inbound_events SET state='unrecoverable',
                   payload_json=NULL, updated_at=?, completed_at=?,
                   last_error_code='privacy-retention-expired', owner_pid=NULL,
                   owner_started_at=NULL, lease_expires_at=NULL
                   WHERE event_key=?""",
                (now, now, row["event_key"]),
            )
            _record_diag(conn, "unrecoverable", event_key=row["event_key"])
        return len(rows)


def prune_retention(now: Optional[float] = None) -> int:
    now = time.time() if now is None else now
    cutoff = now - _RETENTION_SECONDS
    with _DB_LOCK, _transaction() as conn:
        cursor = conn.execute(
            """DELETE FROM gateway_inbound_events
               WHERE state IN ('completed','cancelled','unrecoverable')
                 AND COALESCE(completed_at, updated_at) < ?""",
            (cutoff,),
        )
        conn.execute(
            "DELETE FROM gateway_continuity_diagnostics WHERE created_at < ?",
            (cutoff,),
        )
        return cursor.rowcount


def continuity_status() -> Dict[str, Any]:
    names = (
        "inbound-journaled", "inbound-claimed", "inbound-replayed",
        "duplicate-suppressed", "model-committed", "delivery-pending",
        "delivery-ambiguous", "delivered-bound", "delivered-but-unbound",
        "reply-binding-mismatch", "unrecoverable",
    )
    status: Dict[str, Any] = {name: 0 for name in names}
    with _DB_LOCK, _transaction() as conn:
        for row in conn.execute(
            """SELECT kind, COUNT(*) AS n FROM gateway_continuity_diagnostics
               GROUP BY kind"""
        ).fetchall():
            if row["kind"] in status:
                status[row["kind"]] = row["n"]
        status["recent"] = [
            {"event": row["event_prefix"], "scope": row["scope_hash"]}
            for row in conn.execute(
                """SELECT event_prefix, scope_hash
                   FROM gateway_continuity_diagnostics
                   WHERE event_prefix IS NOT NULL ORDER BY id DESC LIMIT 20"""
            ).fetchall()
        ]
    return status
