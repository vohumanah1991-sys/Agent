"""Persisted, deduplicated board-level Kanban escalation.

Task subscriptions answer "tell this origin what happened to this task".  Board
incidents answer the separate reliability question "the board cannot safely make
progress and no task origin is subscribed".  Incidents never mutate task state.
"""

from __future__ import annotations

import hashlib
import json
import time
from dataclasses import dataclass
from typing import Any, Iterable, Optional

from agent.redact import redact_sensitive_text


@dataclass(frozen=True)
class BoardIncident:
    incident_id: str
    fingerprint: str
    generation: int
    condition: str
    task_id: Optional[str]
    run_id: Optional[int]
    summary: str
    evidence: dict[str, Any]
    state: str
    delivery_state: str
    occurrences: int
    first_seen: int
    last_seen: int
    acknowledged_at: Optional[int]
    acknowledged_by: Optional[str]
    resolved_at: Optional[int]


def ensure_schema(conn: Any) -> None:
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS kanban_board_incidents (
            incident_id TEXT PRIMARY KEY,
            fingerprint TEXT NOT NULL,
            material_hash TEXT NOT NULL DEFAULT '',
            generation INTEGER NOT NULL,
            condition TEXT NOT NULL,
            task_id TEXT,
            run_id INTEGER,
            summary TEXT NOT NULL,
            evidence TEXT NOT NULL DEFAULT '{}',
            state TEXT NOT NULL DEFAULT 'open',
            delivery_state TEXT NOT NULL DEFAULT 'pending',
            occurrences INTEGER NOT NULL DEFAULT 1,
            first_seen INTEGER NOT NULL,
            last_seen INTEGER NOT NULL,
            delivery_claimed_at INTEGER,
            delivered_at INTEGER,
            acknowledged_at INTEGER,
            acknowledged_by TEXT,
            resolved_at INTEGER,
            UNIQUE(fingerprint, generation)
        )
        """
    )
    columns = {
        row[1]
        for row in conn.execute("PRAGMA table_info(kanban_board_incidents)").fetchall()
    }
    if "delivery_claimed_at" not in columns:
        conn.execute(
            "ALTER TABLE kanban_board_incidents ADD COLUMN delivery_claimed_at INTEGER"
        )
    if "material_hash" not in columns:
        conn.execute(
            "ALTER TABLE kanban_board_incidents ADD COLUMN material_hash TEXT NOT NULL DEFAULT ''"
        )
    conn.execute(
        "CREATE INDEX IF NOT EXISTS idx_board_incident_delivery "
        "ON kanban_board_incidents(state, delivery_state, first_seen)"
    )
    conn.commit()


def _fingerprint(condition: str, stable_key: str) -> str:
    return hashlib.sha256(f"{condition}\0{stable_key}".encode()).hexdigest()


def _row(row: Any) -> BoardIncident:
    try:
        evidence = json.loads(row["evidence"] or "{}")
    except (ValueError, TypeError):
        evidence = {}
    if not isinstance(evidence, dict):
        evidence = {}
    return BoardIncident(
        incident_id=row["incident_id"],
        fingerprint=row["fingerprint"],
        generation=int(row["generation"]),
        condition=row["condition"],
        task_id=row["task_id"],
        run_id=int(row["run_id"]) if row["run_id"] is not None else None,
        summary=row["summary"],
        evidence=evidence,
        state=row["state"],
        delivery_state=row["delivery_state"],
        occurrences=int(row["occurrences"]),
        first_seen=int(row["first_seen"]),
        last_seen=int(row["last_seen"]),
        acknowledged_at=(
            int(row["acknowledged_at"])
            if row["acknowledged_at"] is not None
            else None
        ),
        acknowledged_by=row["acknowledged_by"],
        resolved_at=int(row["resolved_at"]) if row["resolved_at"] is not None else None,
    )


def get_incident(conn: Any, incident_id: str) -> Optional[BoardIncident]:
    ensure_schema(conn)
    row = conn.execute(
        "SELECT * FROM kanban_board_incidents WHERE incident_id = ?",
        (incident_id,),
    ).fetchone()
    return _row(row) if row is not None else None


INCIDENT_COOLDOWN_SECONDS = 86400  # 24h: at most one page per board+condition per day


def upsert_incident(
    conn: Any,
    *,
    condition: str,
    stable_key: str,
    material_key: Optional[str] = None,
    summary: str,
    task_id: Optional[str] = None,
    run_id: Optional[int] = None,
    evidence: Optional[dict[str, Any]] = None,
    now: Optional[int] = None,
) -> BoardIncident:
    """Open or touch one stable incident without re-notifying acknowledged work."""
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    fingerprint = _fingerprint(condition, stable_key)
    material_hash = hashlib.sha256(
        str(material_key if material_key is not None else stable_key).encode()
    ).hexdigest()
    summary = redact_sensitive_text(str(summary or condition), force=True)[:1000]
    def _sanitize(value: Any) -> Any:
        if isinstance(value, dict):
            return {str(key)[:120]: _sanitize(item) for key, item in value.items()}
        if isinstance(value, list):
            return [_sanitize(item) for item in value[:100]]
        if value is None or isinstance(value, (bool, int, float)):
            return value
        return redact_sensitive_text(str(value), force=True)[:1000]

    safe_evidence = _sanitize(json.loads(json.dumps(evidence or {}, default=str)))
    encoded = json.dumps(safe_evidence, sort_keys=True)
    with conn:
        existing = conn.execute(
            "SELECT * FROM kanban_board_incidents "
            "WHERE fingerprint = ? AND state IN ('open', 'acknowledged') "
            "ORDER BY generation DESC LIMIT 1",
            (fingerprint,),
        ).fetchone()
        if (
            existing is not None
            and str(existing["material_hash"] or "") != material_hash
            and existing["state"] != "acknowledged"
            and existing["delivery_state"] == "sent"
        ):
            conn.execute(
                "UPDATE kanban_board_incidents SET state = 'resolved', resolved_at = ? "
                "WHERE incident_id = ?",
                (ts, existing["incident_id"]),
            )
            existing = None
        if existing is not None:
            conn.execute(
                "UPDATE kanban_board_incidents SET last_seen = ?, occurrences = occurrences + 1, "
                "summary = ?, evidence = ?, material_hash = ?, run_id = COALESCE(?, run_id) "
                "WHERE incident_id = ?",
                (ts, summary, encoded, material_hash, run_id, existing["incident_id"]),
            )
            return get_incident(conn, existing["incident_id"])  # type: ignore[return-value]
        # Alert-flood cooldown: same fingerprint already delivered within the
        # cooldown window -> refresh the ledger but do NOT spawn a new
        # generation, so recurring conditions cannot re-page repeatedly
        # (resolve/reopen cycles from reconcile_incidents become silent).
        recent = conn.execute(
            "SELECT incident_id, delivery_state, delivered_at FROM "
            "kanban_board_incidents WHERE fingerprint = ? "
            "ORDER BY generation DESC LIMIT 1",
            (fingerprint,),
        ).fetchone()
        if recent is not None and str(recent["delivery_state"]) == "sent":
            delivered_ts = int(recent["delivered_at"] or 0)
            if ts - delivered_ts < INCIDENT_COOLDOWN_SECONDS:
                conn.execute(
                    "UPDATE kanban_board_incidents SET last_seen = ?, "
                    "occurrences = occurrences + 1, summary = ?, evidence = ? "
                    "WHERE incident_id = ?",
                    (ts, summary, encoded, recent["incident_id"]),
                )
                return get_incident(conn, recent["incident_id"])  # type: ignore[return-value]
        previous = conn.execute(
            "SELECT COALESCE(MAX(generation), 0) FROM kanban_board_incidents "
            "WHERE fingerprint = ?",
            (fingerprint,),
        ).fetchone()[0]
        generation = int(previous) + 1
        incident_id = f"ki_{fingerprint[:12]}_{generation}"
        conn.execute(
            "INSERT INTO kanban_board_incidents "
            "(incident_id, fingerprint, material_hash, generation, condition, task_id, run_id, "
            "summary, evidence, state, delivery_state, occurrences, first_seen, last_seen) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'open', 'pending', 1, ?, ?)",
            (
                incident_id,
                fingerprint,
                material_hash,
                generation,
                condition,
                task_id,
                run_id,
                summary,
                encoded,
                ts,
                ts,
            ),
        )
    return get_incident(conn, incident_id)  # type: ignore[return-value]


def list_pending_delivery(conn: Any, *, limit: int = 20) -> list[BoardIncident]:
    ensure_schema(conn)
    stale_before = int(time.time()) - 300
    with conn:
        conn.execute(
            "UPDATE kanban_board_incidents SET delivery_state = 'pending', "
            "delivery_claimed_at = NULL WHERE state = 'open' "
            "AND delivery_state = 'sending' AND delivery_claimed_at < ?",
            (stale_before,),
        )
    rows = conn.execute(
        "SELECT * FROM kanban_board_incidents "
        "WHERE state = 'open' AND delivery_state = 'pending' "
        "ORDER BY first_seen, incident_id LIMIT ?",
        (max(1, min(100, int(limit))),),
    ).fetchall()
    return [_row(row) for row in rows]


def claim_delivery(conn: Any, incident_id: str, *, now: Optional[int] = None) -> bool:
    """Atomically reserve one still-open incident immediately before sending."""
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    with conn:
        cur = conn.execute(
            "UPDATE kanban_board_incidents SET delivery_state = 'sending', "
            "delivery_claimed_at = ? WHERE incident_id = ? AND state = 'open' "
            "AND delivery_state = 'pending'",
            (ts, incident_id),
        )
    return cur.rowcount == 1


def release_delivery_claim(conn: Any, incident_id: str) -> bool:
    """Return a failed send reservation to pending for bounded retry."""
    ensure_schema(conn)
    with conn:
        cur = conn.execute(
            "UPDATE kanban_board_incidents SET delivery_state = 'pending', "
            "delivery_claimed_at = NULL WHERE incident_id = ? AND state = 'open' "
            "AND delivery_state = 'sending'",
            (incident_id,),
        )
    return cur.rowcount == 1


def mark_delivered(conn: Any, incident_id: str, *, now: Optional[int] = None) -> bool:
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    with conn:
        cur = conn.execute(
            "UPDATE kanban_board_incidents SET delivery_state = 'sent', delivered_at = ? "
            "WHERE incident_id = ? AND state = 'open' AND delivery_state = 'sending'",
            (ts, incident_id),
        )
    return cur.rowcount == 1


def acknowledge_incident(
    conn: Any,
    incident_id: str,
    *,
    actor: str,
    now: Optional[int] = None,
) -> bool:
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    actor = redact_sensitive_text(str(actor or "operator"), force=True)[:120]
    with conn:
        cur = conn.execute(
            "UPDATE kanban_board_incidents SET state = 'acknowledged', "
            "acknowledged_at = ?, acknowledged_by = ? "
            "WHERE incident_id = ? AND state = 'open'",
            (ts, actor, incident_id),
        )
    return cur.rowcount == 1


def reconcile_incidents(
    conn: Any,
    *,
    active_fingerprints: set[str],
    now: Optional[int] = None,
) -> int:
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    rows = conn.execute(
        "SELECT incident_id, fingerprint FROM kanban_board_incidents "
        "WHERE state IN ('open', 'acknowledged')"
    ).fetchall()
    resolved = 0
    with conn:
        for row in rows:
            if row["fingerprint"] in active_fingerprints:
                continue
            resolved += conn.execute(
                "UPDATE kanban_board_incidents SET state = 'resolved', resolved_at = ? "
                "WHERE incident_id = ? AND state IN ('open', 'acknowledged')",
                (ts, row["incident_id"]),
            ).rowcount
    return resolved


def _latest_block(conn: Any, task_id: str) -> tuple[Optional[int], str]:
    row = conn.execute(
        "SELECT id, summary FROM task_runs WHERE task_id = ? AND outcome = 'blocked' "
        "ORDER BY id DESC LIMIT 1",
        (task_id,),
    ).fetchone()
    if row is None:
        return None, ""
    return int(row["id"]), str(row["summary"] or "")


def _open(
    conn: Any,
    active: dict[tuple[str, str], list[dict[str, Any]]],
    *,
    condition: str,
    stable_key: str,
    summary: str,
    task_id: Optional[str],
    run_id: Optional[int],
    evidence: dict[str, Any],
    now: int,
) -> None:
    """Collect one candidate; scanner flushes one aggregate per board condition."""
    del conn, now
    active.setdefault((condition, stable_key), []).append(
        {
            "summary": summary,
            "task_id": task_id,
            "run_id": run_id,
            "evidence": evidence,
        }
    )


def scan_board_incidents(
    conn: Any,
    *,
    board: str,
    adaptive_config: Optional[Any],
    failure_limit: int,
    now: Optional[int] = None,
) -> set[str]:
    """Detect only conditions that have no safe autonomous next action."""
    ensure_schema(conn)
    ts = int(time.time() if now is None else now)
    active: dict[tuple[str, str], list[dict[str, Any]]] = {}
    rows = conn.execute(
        "SELECT id, title, assignee, status, block_kind, block_recurrences, "
        "consecutive_failures, current_run_id FROM tasks "
        "WHERE status NOT IN ('done', 'archived')"
    ).fetchall()
    max_cycles = int(getattr(adaptive_config, "max_recovery_cycles", 2) or 2)
    for task in rows:
        task_id = task["id"]
        run_id, reason = _latest_block(conn, task_id)
        lower_reason = reason.lower()
        lower_title = str(task["title"] or "").lower()
        block_kind = task["block_kind"]

        if task["status"] == "blocked" and str(reason).lower().startswith("review-required:"):
            _open(
                conn,
                active,
                condition="review_deadlock",
                stable_key=f"{board}:review_deadlock",
                summary=f"Review lifecycle deadlock: {task['title']}",
                task_id=task_id,
                run_id=run_id,
                evidence={"reason": reason, "block_kind": block_kind},
                now=ts,
            )
        elif task["status"] == "blocked" and block_kind in {"needs_input", "capability"}:
            condition = (
                "security_gate"
                if "security" in lower_title or "security" in lower_reason
                else "input_gate"
            )
            _open(
                conn,
                active,
                condition=condition,
                stable_key=f"{board}:{condition}",
                summary=f"Human gate requires attention: {task['title']}",
                task_id=task_id,
                run_id=run_id,
                evidence={"reason": reason, "block_kind": block_kind},
                now=ts,
            )

        if task["status"] == "blocked" and block_kind in {"recoverable", "transient"}:
            cycle_count = int(
                conn.execute(
                    "SELECT COUNT(*) FROM tasks WHERE created_by = 'adaptive-supervisor' "
                    "AND idempotency_key LIKE ?",
                    (f"adaptive-supervisor:{board}:{task_id}:%",),
                ).fetchone()[0]
            )
            if cycle_count >= max_cycles:
                _open(
                    conn,
                    active,
                    condition="recovery_exhausted",
                    stable_key=f"{board}:recovery_exhausted",
                    summary=f"Autonomous recovery exhausted: {task['title']}",
                    task_id=task_id,
                    run_id=run_id,
                    evidence={"cycles": cycle_count, "reason": reason},
                    now=ts,
                )

        if int(task["consecutive_failures"] or 0) >= max(1, int(failure_limit)):
            _open(
                conn,
                active,
                condition="repeated_crash",
                stable_key=f"{board}:repeated_crash",
                summary=f"Worker repeatedly crashed: {task['title']}",
                task_id=task_id,
                run_id=run_id,
                evidence={"consecutive_failures": task["consecutive_failures"]},
                now=ts,
            )

        if task["status"] not in {"blocked", "triage", "review"}:
            continue
        judge = conn.execute(
            "SELECT json_extract(payload, '$.fingerprint') AS fingerprint, COUNT(*) AS n, "
            "MAX(id) AS event_id FROM task_events "
            "WHERE task_id = ? AND kind = 'completion_judge_rejected' "
            "AND run_id IS ? "
            "GROUP BY json_extract(payload, '$.fingerprint') HAVING COUNT(*) >= 2",
            (task_id, task["current_run_id"]),
        ).fetchall()
        for loop in judge:
            if not loop["fingerprint"]:
                continue
            _open(
                conn,
                active,
                condition="completion_judge_loop",
                stable_key=f"{board}:completion_judge_loop",
                summary=f"Completion judge repeated an identical rejection: {task['title']}",
                task_id=task_id,
                run_id=run_id,
                evidence={"judge_fingerprint": loop["fingerprint"], "count": loop["n"]},
                now=ts,
            )

    active_fingerprints: set[str] = set()
    for (condition, stable_key), candidates in sorted(active.items()):
        material_rows = sorted(
            {
                json.dumps(
                    {
                        "task_id": item["task_id"],
                        "run_id": item["run_id"],
                        "evidence": item["evidence"],
                    },
                    sort_keys=True,
                    default=str,
                )
                for item in candidates
            }
        )
        decoded = [json.loads(item) for item in material_rows]
        lead = candidates[0]
        count = len(decoded)
        summary = str(lead["summary"])
        if count > 1:
            summary = f"{count} tasks require attention for {condition.replace('_', ' ')}"
        incident = upsert_incident(
            conn,
            condition=condition,
            stable_key=stable_key,
            material_key=(
                None if count > 1 else json.dumps(decoded, sort_keys=True)
            ),
            summary=summary,
            task_id=lead["task_id"] if count == 1 else None,
            run_id=lead["run_id"] if count == 1 else None,
            evidence={
                "count": count,
                "task_ids": [item.get("task_id") for item in decoded],
                "details": decoded,
            },
            now=ts,
        )
        active_fingerprints.add(incident.fingerprint)

    reconcile_incidents(conn, active_fingerprints=active_fingerprints, now=ts)
    return active_fingerprints


def format_incident_message(board: str, incident: BoardIncident) -> str:
    task = f" task `{incident.task_id}`" if incident.task_id else ""
    return (
        f"🚨 Kanban board `{board}` needs human attention\n"
        f"Condition: `{incident.condition}`{task}\n"
        f"{incident.summary}\n"
        f"Incident: `{incident.incident_id}`\n"
        f"Acknowledge: `/kanban --board {board} incident-ack {incident.incident_id}`"
    )
