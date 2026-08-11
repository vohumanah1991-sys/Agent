"""Failing-first contract: zero-loss gateway restart message continuity — schema.

Contract source: approved L3 plan
``/private/tmp/dev-hermes-restart-message-continuity-plan-20260811.md`` (base
``c0106e50e7ecedb3ce34e785d949725dc4e0e457``). This file pins the durable
schema half of the plan (§2.3, §3.1, §5, matrix items 1 and 14):

- ``gateway_inbound_events`` — durable inbound journal with a UNIQUE index on
  the qualified identity tuple and a CHECK-constrained state machine.
- ``gateway_delivery_bindings`` — outbound visible-delivery bindings with a
  UNIQUE index on ``(platform, chat_id, thread_id, platform_message_id)``.
- additive columns on the existing ``delivery_obligations`` table (the plan
  extends it without a destructive migration).
- DDL idempotency, old-row readability, body clearing on terminal states, and
  bounded tombstones (privacy retention is not weakened).

The new module is ``gateway.message_continuity`` (same ``state.db``, WAL,
lock, transaction, owner PID + process-start conventions as
``gateway.delivery_ledger``). Until the module exists these tests fail with
``ModuleNotFoundError`` — the expected failing-first signature. The one test
that only touches the EXISTING ``delivery_obligations`` table
(``test_delivery_obligations_gains_additive_columns``) fails behaviorally on
baseline because the columns are absent.

Baseline expectation (recorded in the TDD commit): every test in this file
fails for exactly one of two reasons — missing ``gateway.message_continuity``
module, or missing additive ``delivery_obligations`` columns.
"""

from __future__ import annotations

import time

import pytest

from gateway import delivery_ledger as dl

# ---------------------------------------------------------------------------
# Contract constants — the exact surface the implementer must provide.
# ---------------------------------------------------------------------------

INBOUND_TABLE = "gateway_inbound_events"
BINDINGS_TABLE = "gateway_delivery_bindings"

INBOUND_STATES = (
    "accepted",
    "claimed",
    "model_committed",
    "delivery_pending",
    "ambiguous",
    "completed",
    "cancelled",
    "unrecoverable",
)

# Columns the plan pins for gateway_inbound_events (§2.3).
INBOUND_COLUMNS = {
    "event_key",
    "profile_scope",
    "platform",
    "chat_id",
    "thread_id",
    "sender_scope",
    "platform_message_id",
    "session_key",
    "session_id",
    "transcript_user_row_id",
    "transcript_assistant_row_id",
    "payload_json",
    "payload_sha256",
    "state",
    "owner_pid",
    "owner_started_at",
    "lease_expires_at",
    "attempts",
    "accepted_at",
    "updated_at",
    "completed_at",
    "last_error_code",
}

# Columns the plan pins for gateway_delivery_bindings (§3.1).
BINDINGS_COLUMNS = {
    "binding_id",
    "platform",
    "chat_id",
    "thread_id",
    "platform_message_id",
    "profile_scope",
    "owner_user_scope",
    "session_key",
    "session_id",
    "transcript_message_row_id",
    "source_event_key",
    "delivery_kind",
    "segment_index",
    "content_sha256",
    "reply_anchor_message_id",
    "created_at",
}

# Additive delivery_obligations columns the plan requires (§3.1).
ADDITIVE_OBLIGATION_COLUMNS = {
    "source_event_key",
    "session_id",
    "transcript_message_row_id",
    "profile_scope",
    "owner_user_scope",
    "platform_message_id",
    "reply_anchor_message_id",
    "delivery_state",
}


def _mc():
    """Lazy import so sibling tests in this file can fail behaviorally on
    baseline even while the new module does not exist yet."""
    import gateway.message_continuity as mc  # noqa: PLC0415 — expected baseline failure

    return mc


@pytest.fixture(autouse=True)
def _fresh_db(tmp_path, monkeypatch):
    """Isolated state.db per test (mirrors tests/gateway/test_delivery_ledger.py)."""
    home = tmp_path / ".hermes"
    home.mkdir()
    monkeypatch.setattr(dl, "_db_path", lambda: home / "state.db")
    yield home / "state.db"


def _table_columns(conn, table: str) -> set[str]:
    return {row[1] for row in conn.execute(f"PRAGMA table_info({table})").fetchall()}


def _table_sql(conn, table: str) -> str:
    row = conn.execute(
        "SELECT sql FROM sqlite_master WHERE type='table' AND name=?", (table,)
    ).fetchone()
    return row[0] if row else ""


def _index_names(conn, table: str) -> list[str]:
    return [
        row[1]
        for row in conn.execute(f"PRAGMA index_list({table})").fetchall()
    ]


def _index_columns(conn, index_name: str) -> list[str]:
    return [
        row[2]
        for row in conn.execute(f"PRAGMA index_info({index_name})").fetchall()
    ]


# ---------------------------------------------------------------------------
# gateway_inbound_events schema
# ---------------------------------------------------------------------------


class TestInboundTable:
    def test_inbound_table_exists_with_required_columns(self):
        mc = _mc()
        with mc._connect() as conn:  # noqa: SLF001 — contract probe
            cols = _table_columns(conn, INBOUND_TABLE)
        assert INBOUND_COLUMNS <= cols, (
            f"gateway_inbound_events missing required columns: "
            f"{sorted(INBOUND_COLUMNS - cols)}"
        )

    def test_inbound_qualified_identity_is_unique(self):
        mc = _mc()
        with mc._connect() as conn:  # noqa: SLF001
            names = _index_names(conn, INBOUND_TABLE)
        unique_idx = [n for n in names if "uniq" in n.lower() or "uq" in n.lower()]
        assert unique_idx, "no UNIQUE index found on gateway_inbound_events"
        cols = _index_columns(conn, unique_idx[0])
        # The qualified identity tuple must be covered by one unique index.
        for required in (
            "profile_scope",
            "platform",
            "chat_id",
            "thread_id",
            "sender_scope",
            "platform_message_id",
        ):
            assert required in cols, (
                f"UNIQUE index {unique_idx[0]} missing identity column {required}"
            )

    def test_inbound_state_check_constraint(self):
        mc = _mc()
        with mc._connect() as conn:  # noqa: SLF001
            sql = _table_sql(conn, INBOUND_TABLE)
        assert "CHECK" in sql.upper(), "gateway_inbound_events has no CHECK constraint"
        for state in INBOUND_STATES:
            assert state in sql, f"state CHECK missing allowed value {state!r}"

    def test_inbound_state_rejects_unknown_value(self):
        """The CHECK constraint is real: an off-contract state must be refused."""
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default",
            platform="telegram",
            chat_id="100",
            thread_id="",
            sender_scope="u1",
            platform_message_id="m1",
        )
        with mc._connect() as conn:  # noqa: SLF001
            with pytest.raises(Exception):  # sqlite3.IntegrityError
                conn.execute(
                    f"INSERT INTO {INBOUND_TABLE} ("
                    "event_key, profile_scope, platform, chat_id, thread_id, "
                    "sender_scope, platform_message_id, session_key, payload_json, "
                    "payload_sha256, state, attempts, accepted_at, updated_at"
                    ") VALUES (?, 'default', 'telegram', '100', '', 'u1', 'm1', "
                    "'sk', '{}', 'hash', 'bogus-state', 0, ?, ?)",
                    (key, time.time(), time.time()),
                )

    def test_inbound_ddl_is_idempotent(self):
        mc = _mc()
        mc._initialize_schema(mc._connect())  # noqa: SLF001
        mc._initialize_schema(mc._connect())  # noqa: SLF001 — second init must be a no-op
        with mc._connect() as conn:  # noqa: SLF001
            cols = _table_columns(conn, INBOUND_TABLE)
        assert INBOUND_COLUMNS <= cols


# ---------------------------------------------------------------------------
# gateway_delivery_bindings schema
# ---------------------------------------------------------------------------


class TestBindingsTable:
    def test_bindings_table_exists_with_required_columns(self):
        mc = _mc()
        with mc._connect() as conn:  # noqa: SLF001
            cols = _table_columns(conn, BINDINGS_TABLE)
        assert BINDINGS_COLUMNS <= cols, (
            f"gateway_delivery_bindings missing required columns: "
            f"{sorted(BINDINGS_COLUMNS - cols)}"
        )

    def test_bindings_platform_message_identity_is_unique(self):
        mc = _mc()
        with mc._connect() as conn:  # noqa: SLF001
            names = _index_names(conn, BINDINGS_TABLE)
        unique_idx = [n for n in names if "uniq" in n.lower() or "uq" in n.lower()]
        assert unique_idx, "no UNIQUE index found on gateway_delivery_bindings"
        cols = _index_columns(conn, unique_idx[0])
        for required in ("platform", "chat_id", "thread_id", "platform_message_id"):
            assert required in cols, (
                f"UNIQUE index {unique_idx[0]} missing column {required}"
            )

    def test_bindings_ddl_is_idempotent(self):
        mc = _mc()
        mc._initialize_schema(mc._connect())  # noqa: SLF001
        mc._initialize_schema(mc._connect())  # noqa: SLF001
        with mc._connect() as conn:  # noqa: SLF001
            cols = _table_columns(conn, BINDINGS_TABLE)
        assert BINDINGS_COLUMNS <= cols


# ---------------------------------------------------------------------------
# Additive delivery_obligations migration — fails BEHAVIORALLY on baseline
# ---------------------------------------------------------------------------


class TestObligationsAdditiveMigration:
    def test_delivery_obligations_gains_additive_columns(self):
        """The plan extends delivery_obligations additively (§3.1). On baseline
        these columns do not exist — this is a real behavioral failure, not an
        import failure."""
        with dl._connect() as conn:
            cols = _table_columns(conn, "delivery_obligations")
        missing = sorted(ADDITIVE_OBLIGATION_COLUMNS - cols)
        assert not missing, (
            f"delivery_obligations missing additive columns: {missing}"
        )

    def test_legacy_delivery_rows_stay_readable_after_continuity_init(self):
        """Old delivery-obligation rows survive the additive migration."""
        dl.record_obligation(
            obligation_id="legacy-1",
            session_key="agent:main:telegram:dm:100",
            platform="telegram",
            chat_id="100",
            thread_id="t1",
            content="old answer",
        )
        mc = _mc()
        mc._initialize_schema(mc._connect())  # noqa: SLF001 — additive, no destructive DDL
        with dl._connect() as conn:
            row = conn.execute(
                "SELECT obligation_id, content, state FROM delivery_obligations "
                "WHERE obligation_id='legacy-1'"
            ).fetchone()
        assert row is not None
        assert row[1] == "old answer"
        assert row[2] == "pending"


# ---------------------------------------------------------------------------
# Retention / privacy (matrix item 14)
# ---------------------------------------------------------------------------


class TestRetentionAndTombstones:
    def test_completed_event_clears_payload_body(self):
        """Terminal completion must clear payload_json immediately while
        keeping a bounded tombstone for duplicate suppression."""
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        mc.admit_event(
            mc.deserialize_event(
                {
                    "text": "hello",
                    "message_type": "text",
                    "platform": "telegram",
                    "chat_id": "100",
                    "thread_id": "",
                    "user_id": "u1",
                    "message_id": "m1",
                }
            ),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=999999999, owner_started_at=1,
        )
        mc.stage_delivery(key, obligation_id="ob-1",
                          owner_pid=999999999, owner_started_at=1)
        mc.complete_event(key, owner_pid=999999999, owner_started_at=1)

        row = mc.get_event(key)
        assert row["state"] == "completed"
        assert row["payload_json"] in (None, ""), (
            "completed event must clear payload_json"
        )
        assert row["payload_sha256"]  # tombstone keeps the identity hash

    def test_cancelled_event_clears_payload_body(self):
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        mc.admit_event(
            mc.deserialize_event(
                {
                    "text": "hello",
                    "message_type": "text",
                    "platform": "telegram",
                    "chat_id": "100",
                    "thread_id": "",
                    "user_id": "u1",
                    "message_id": "m1",
                }
            ),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        mc.mark_cancelled(key, owner_pid=999999999, owner_started_at=1)
        row = mc.get_event(key)
        assert row["state"] == "cancelled"
        assert row["payload_json"] in (None, "")

    def test_privacy_expiry_transitions_to_unrecoverable_without_body(self):
        """An unresolved payload past the privacy retention window loses its
        body and transitions to unrecoverable with a body-free reason — privacy
        is never weakened to preserve an event."""
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        mc.admit_event(
            mc.deserialize_event(
                {
                    "text": "privacy-sensitive body",
                    "message_type": "text",
                    "platform": "telegram",
                    "chat_id": "100",
                    "thread_id": "",
                    "user_id": "u1",
                    "message_id": "m1",
                }
            ),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        cleared = mc.enforce_privacy_expiry(now=time.time() + 10 * 24 * 3600)
        assert cleared >= 1
        row = mc.get_event(key)
        assert row["state"] == "unrecoverable"
        assert row["payload_json"] in (None, "")
        assert row["last_error_code"], "body-free reason code expected"
        assert "privacy" in (row["last_error_code"] or "").lower()

    def test_tombstones_are_bounded(self):
        """Completed tombstones are pruned after the bounded window (default
        seven days, matching the delivery ledger); they do not accumulate
        forever."""
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        mc.admit_event(
            mc.deserialize_event(
                {
                    "text": "hi",
                    "message_type": "text",
                    "platform": "telegram",
                    "chat_id": "100",
                    "thread_id": "",
                    "user_id": "u1",
                    "message_id": "m1",
                }
            ),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        mc.complete_event(key, owner_pid=None, owner_started_at=None)
        pruned = mc.prune_retention(now=time.time() + 8 * 24 * 3600)
        assert pruned >= 1
        assert mc.get_event(key) is None
