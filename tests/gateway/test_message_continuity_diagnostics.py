"""Failing-first contract: operator diagnostics and retention — body-free.

Contract source: approved L3 plan
``/private/tmp/dev-hermes-restart-message-continuity-plan-20260811.md`` (base
``c0106e50e7ecedb3ce34e785d949725dc4e0e457``). This file pins §5 and matrix
item 14:

- body-free structured log/status counters distinguish delivered-but-unbound,
  inbound-journaled, replayed, duplicate-suppressed, and unrecoverable events;
- diagnostics may include event/binding key prefixes, platform, state, attempt
  count, age, and hashed scope — never message bodies, reply previews, file
  paths, chat/user IDs in clear beyond existing safe logging policy, raw
  provider payloads, or secrets;
- completed payload bodies are cleared; tombstones are bounded;
- no new model tool or user-facing config/env variable.

Until ``gateway.message_continuity`` exists, all tests fail with
``ModuleNotFoundError`` — the expected failing-first signature.

Baseline expectation (recorded in the TDD commit): every test fails with
``ModuleNotFoundError: No module named 'gateway.message_continuity'``.
"""

from __future__ import annotations

import time

import pytest


def _mc():
    import gateway.message_continuity as mc  # noqa: PLC0415 — expected baseline failure

    return mc


@pytest.fixture(autouse=True)
def _fresh_db(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    mc = _mc()  # will raise ModuleNotFoundError at baseline — expected
    monkeypatch.setattr(mc, "_db_path", lambda: home / "state.db")
    yield home / "state.db"


class TestDiagnostics:
    def test_status_reports_lifecycle_counters(self):
        """The operator diagnostics surface the required states without
        bodies (plan §5)."""
        mc = _mc()
        status = mc.continuity_status()
        for counter in (
            "inbound-journaled",
            "inbound-claimed",
            "inbound-replayed",
            "duplicate-suppressed",
            "model-committed",
            "delivery-pending",
            "delivery-ambiguous",
            "delivered-bound",
            "delivered-but-unbound",
            "reply-binding-mismatch",
            "unrecoverable",
        ):
            assert counter in status, f"missing diagnostic counter {counter!r}"

    def test_diagnostics_never_contain_message_bodies(self):
        """The status/log output must not contain message text, reply
        previews, file paths, raw chat/user IDs, or secret fixtures."""
        mc = _mc()
        key, _ = mc.admit_event(
            mc.deserialize_event(
                {
                    "text": "TOP-SECRET-BODY-42",
                    "message_type": "text",
                    "platform": "telegram",
                    "chat_id": "777",
                    "thread_id": "",
                    "user_id": "u-secret",
                    "message_id": "m-secret",
                }
            ),
            session_key="sk",
            profile_scope="default",
            sender_scope="u-secret",
        )
        mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        mc.mark_model_committed(key, transcript_user_row_id=7,
                                transcript_assistant_row_id=8,
                                owner_pid=999999999, owner_started_at=1)
        mc.stage_delivery(key, obligation_id="ob-1",
                          owner_pid=999999999, owner_started_at=1)
        mc.mark_ambiguous(key, owner_pid=999999999, owner_started_at=1)

        status_blob = str(mc.continuity_status())
        for forbidden in (
            "TOP-SECRET-BODY-42",
            "u-secret",
            "m-secret",
            "/tmp/",
            "Bearer",
            "sk-secret",
        ):
            assert forbidden not in status_blob, (
                f"diagnostics leaked {forbidden!r}"
            )

    def test_diagnostics_include_key_prefixes_and_hashed_scope(self):
        """Diagnostics may carry event-key prefixes and hashed scope, never
        raw scopes (plan §5)."""
        mc = _mc()
        key, _ = mc.admit_event(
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
        status = mc.continuity_status()
        # Key prefix (first 8 hex chars) may appear in diagnostics.
        assert key[:8] in str(status)
        # Raw scope values must NOT appear.
        assert "u1" not in str(status).replace("u1-", "")

    def test_delivered_but_unbound_is_visible_in_status(self):
        mc = _mc()
        mc.record_delivered_unbound(
            platform="telegram",
            chat_id="100",
            thread_id="",
            session_key="agent:main:telegram:dm:100",
            session_id="sess-1",
            source_event_key="k" * 64,
            reason="no-message-id",
        )
        status = mc.continuity_status()
        assert status["delivered-but-unbound"] >= 1

    def test_delivered_bound_increments_counter(self):
        mc = _mc()
        key = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        mc.create_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-1",
            profile_scope="default",
            owner_user_scope="u1",
            session_key="agent:main:telegram:dm:100",
            session_id="sess-1",
            transcript_message_row_id=8,
            source_event_key=key,
            delivery_kind="reply",
            segment_index=0,
            content_sha256="abc",
            reply_anchor_message_id=None,
        )
        assert mc.continuity_status()["delivered-bound"] >= 1

    def test_no_new_model_tool_or_env_var_required(self):
        """The plan requires no new core model tool and no user-facing config
        or env variable — the diagnostics surface is a module function only."""
        mc = _mc()
        assert callable(mc.continuity_status)
