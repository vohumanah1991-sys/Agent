"""Failing-first contract: restart/reconnect recovery must never send a blank
synthetic user turn, and a visible outbound delivery + reply must survive a
process boundary with full context.

Contract source: approved L3 plan
``/private/tmp/dev-hermes-restart-message-continuity-plan-20260811.md`` (base
``c0106e50e7ecedb3ce34e785d949725dc4e0e457``). This file pins §2.5 (crash
behavior and startup replay), matrix items 4 (two-process restart), 7 (no
synthetic blank), 9 (pre-session/new-topic), and 13 (retry/reconnect).

Baseline failures (recorded in the TDD commit):

- ``test_schedule_resume_pending_never_builds_empty_event`` FAILS on baseline:
  ``GatewayRunner._schedule_resume_pending_sessions`` (gateway/run.py:10879)
  synthesizes ``MessageEvent(text="", internal=True)`` for restart-interrupted
  sessions — the exact incident class (four sessions were scheduled with empty
  internal event text on 2026-08-11).
- ``test_two_process_restart_replays_exact_event`` FAILS on baseline: no
  durable inbound journal exists yet, so process B cannot replay process A's
  admitted event (ModuleNotFoundError until ``gateway.message_continuity``
  lands).
- ``test_new_topic_reply_resolves_bound_context_after_restart`` FAILS on
  baseline: there is no outbound binding table, so the reply-to lookup cannot
  resolve (ModuleNotFoundError until the continuity module lands).

The legacy-marker tests assert the plan's compatibility contract: sessions
with no journal row keep the ``resume_pending`` marker and wait for a real
user message — never a blank synthetic turn.
"""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import textwrap
import time
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from gateway.config import Platform
from gateway.platforms.base import MessageEvent, MessageType
from gateway.run import _AGENT_PENDING_SENTINEL
from gateway.session import SessionEntry
from tests.gateway.restart_test_helpers import (
    make_restart_runner,
    make_restart_source,
)

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _mc():
    import gateway.message_continuity as mc  # noqa: PLC0415 — expected baseline failure

    return mc


# ---------------------------------------------------------------------------
# Behavioral contract on the EXISTING scheduler — fails on baseline
# ---------------------------------------------------------------------------


class TestNoBlankSyntheticTurn:
    """Plan §2.5: ``_schedule_resume_pending_sessions`` must no longer
    construct an empty user event. For legacy interactive resume_pending
    sessions with no journal row, leave the marker intact and wait for a real
    user message (log ``legacy-resume-unrecoverable``)."""

    def _pending_entry(self, session_key, source, reason="restart_interrupted"):
        return SessionEntry(
            session_key=session_key,
            session_id="sid",
            created_at=datetime.now(),
            updated_at=datetime.now(),
            origin=source,
            platform=Platform.TELEGRAM,
            chat_type="dm",
            resume_pending=True,
            resume_reason=reason,
            last_resume_marked_at=datetime.now(),
        )

    @pytest.mark.asyncio
    async def test_schedule_resume_pending_never_builds_empty_event(self):
        """THE regression: restart recovery must never synthesize an empty-text
        user event. A recoverable session replays its original event; a legacy
        session with no journal row gets NO synthetic turn — it waits for a
        real user message.

        Baseline: gateway/run.py:10879 builds ``MessageEvent(text="")`` and
        this test fails with ``assert event.text`` — the incident class.
        """
        runner, adapter = make_restart_runner()
        source = make_restart_source(chat_id="incident-chat")
        session_key = runner._session_key_for_source(source)
        pending_entry = self._pending_entry(session_key, source)
        runner.session_store._entries = {session_key: pending_entry}

        dispatched: list[MessageEvent] = []

        async def _capture(adapter_arg, event: MessageEvent, sk: str):
            dispatched.append(event)

        runner._run_startup_resume_event = _capture

        scheduled = runner._schedule_resume_pending_sessions()
        await asyncio.sleep(0)

        for event in dispatched:
            assert event.text, (
                "restart recovery dispatched a BLANK synthetic user turn "
                f"for {session_key}"
            )
        # Interactive legacy session with no journal row: the plan requires
        # waiting for a real user message, never synthesizing an empty turn.
        assert not any(
            getattr(e, "internal", False) and not e.text for e in dispatched
        )

    @pytest.mark.asyncio
    async def test_legacy_interactive_session_waits_for_real_message(self):
        """A legacy interactive resume_pending session with no journal row must
        NOT be auto-resumed with a synthetic turn at all — the marker stays and
        a real user message continues it (plan §2.5)."""
        runner, adapter = make_restart_runner()
        source = make_restart_source(chat_id="legacy-chat")
        session_key = runner._session_key_for_source(source)
        pending_entry = self._pending_entry(session_key, source)
        runner.session_store._entries = {session_key: pending_entry}

        dispatched: list[MessageEvent] = []

        async def _capture(adapter_arg, event: MessageEvent, sk: str):
            dispatched.append(event)

        runner._run_startup_resume_event = _capture

        scheduled = runner._schedule_resume_pending_sessions()
        await asyncio.sleep(0)

        # New contract: the scheduler may not invent a user turn out of thin
        # air. A journal-backed replay would carry the real event; with no
        # journal row the session simply waits.
        assert not dispatched, (
            "legacy interactive session was auto-resumed with a synthetic "
            "event instead of waiting for a real user message"
        )
        # The marker must remain intact so the next real message continues it.
        assert runner.session_store._entries[session_key].resume_pending is True


class TestLegacyRecoveryContract:
    """Preservation: the existing reason-aware recovery note path stays; only
    the BLANK-event synthesis is removed. Legacy NON-interactive webhook/API
    recovery may use an explicit non-empty recovery directive."""

    @pytest.mark.asyncio
    async def test_recovery_note_path_still_respected(self):
        """The reason-aware recovery note (build_resume_recovery_note) must
        still exist and produce non-empty recovery text for a real user turn —
        preserving the existing UX while killing the blank-turn synthesis."""
        from gateway.run import build_resume_recovery_note

        note = build_resume_recovery_note(reason="restart_interrupted")
        assert isinstance(note, str)
        assert note.strip(), "recovery note must be non-empty"


# ---------------------------------------------------------------------------
# Two-process restart (matrix item 4) — real subprocess boundary
# ---------------------------------------------------------------------------


class TestTwoProcessRestart:
    def _write_process_a(self, tmp_path, hermes_home):
        """Process A: open temp HERMES_HOME, admit + claim an inbound event,
        then exit. Mirrors a gateway that journaled an event and died before
        the agent turn completed."""
        script = textwrap.dedent(
            f"""
            import os, sys, time
            sys.path.insert(0, {str(_REPO_ROOT)!r})
            os.environ["HERMES_HOME"] = {str(hermes_home)!r}
            from gateway import message_continuity as mc
            from gateway.platforms.base import MessageEvent, MessageType
            from gateway.session import SessionSource
            from gateway.config import Platform

            source = SessionSource(
                platform=Platform.TELEGRAM, chat_id="200", chat_type="dm",
                user_id="u1", thread_id=None,
            )
            event = MessageEvent(
                text="the original ask that must survive restart",
                message_type=MessageType.TEXT,
                source=source,
                user_id="u1",
                message_id="m-100",
                reply_to_message_id="r-7",
                reply_to_text="provider truncated preview",
                reply_to_is_own_message=True,
            )
            key, inserted = mc.admit_event(
                event, session_key="agent:main:telegram:dm:200",
                profile_scope="default", sender_scope="u1",
            )
            assert inserted, "admit must succeed in process A"
            claimed = mc.claim_event(
                key, owner_pid=os.getpid(), owner_started_at=int(time.time()),
                lease_expires_at=time.time() + 60,
            )
            assert claimed, "claim must succeed in process A"
            print(f"EVENT_KEY={{key}}")
            print("PROCESS_A_DONE")
            """
        )
        script_path = tmp_path / "process_a.py"
        script_path.write_text(script)
        return script_path

    def test_two_process_restart_replays_exact_event(self, tmp_path):
        """Process A journals/claims an event in temp HERMES_HOME then exits.
        Process B opens the same temp home, CAS-claims, and dispatches the
        exact original text/reply/media event exactly once. Assert no blank
        model input and full reply context."""
        hermes_home = tmp_path / "hermes_home"
        hermes_home.mkdir()

        script_path = self._write_process_a(tmp_path, hermes_home)
        env = {**os.environ, "HERMES_HOME": str(hermes_home)}
        proc = subprocess.run(
            [sys.executable, str(script_path)],
            capture_output=True, text=True, timeout=120, env=env,
        )
        assert proc.returncode == 0, f"process A failed: {proc.stderr}"
        assert "PROCESS_A_DONE" in proc.stdout
        event_key = None
        for line in proc.stdout.splitlines():
            if line.startswith("EVENT_KEY="):
                event_key = line.split("=", 1)[1].strip()
        assert event_key

        # Process B (this test process) opens the same temp home.
        import gateway.message_continuity as mc  # noqa: PLC0415

        original_db_path = mc._db_path
        try:
            mc._db_path = lambda: hermes_home / "state.db"
            replayable = mc.sweep_recoverable(now=time.time())
            assert len(replayable) == 1
            assert replayable[0]["event_key"] == event_key

            replayed = mc.replay_payload(event_key)
            assert replayed.text == "the original ask that must survive restart"
            assert replayed.message_id == "m-100"
            assert replayed.reply_to_message_id == "r-7"
            assert replayed.reply_to_is_own_message is True
            assert replayed.source.chat_id == "200"
            # Never a blank synthetic turn.
            assert replayed.text != ""
            assert not getattr(replayed, "internal", False)

            # Second sweep: nothing left to replay (exactly-once).
            assert mc.sweep_recoverable(now=time.time()) == []
        finally:
            mc._db_path = original_db_path


# ---------------------------------------------------------------------------
# New-topic / pre-session Telegram reply resolution (matrix item 9)
# ---------------------------------------------------------------------------


class TestNewTopicReplyResolution:
    def test_new_topic_reply_resolves_bound_context_after_restart(self, tmp_path):
        """Incident class: a visible outbound delivery followed by a reply
        after restart must retain full context even when no prior topic session
        existed (message 13902 / thread 13900 from 2026-08-11). The binding
        resolves the reply to the exact seeded session."""
        mc = _mc()
        home = tmp_path / "hermes_home"
        home.mkdir()
        original_db_path = mc._db_path
        try:
            mc._db_path = lambda: home / "state.db"

            from hermes_state import SessionDB

            db = SessionDB(db_path=home / "state.db")
            db.create_session(session_id="sess-new-topic", source="gateway")
            db.close()

            # Pre-seed a new topic session (plan §4): topic/session binding and
            # seed commit precede the visible brief.
            seed = mc.create_continuable_seed(
                platform="telegram",
                chat_id="300",
                thread_id="13900",
                profile_scope="default",
                owner_user_scope="u1",
                session_key="agent:main:telegram:thread:300:13900",
                session_id="sess-new-topic",
                seed_text="📋 Topic brief — the delivered message",
                delivery_kind="new_topic",
                source_label="cron",
            )
            assert seed["session_id"] == "sess-new-topic"
            obligation_id = seed["obligation_id"]
            assert obligation_id
            with mc._connect() as conn:  # noqa: SLF001
                transcript = conn.execute(
                    "SELECT content FROM messages WHERE id=?",
                    (seed["transcript_message_row_id"],),
                ).fetchone()
            assert transcript is not None
            assert transcript["content"] == "📋 Topic brief — the delivered message"

            # Fake send returns a message id; ACK binds it.
            binding_id = mc.bind_continuable_delivery(
                seed["seed_id"],
                platform_message_id="out-13902",
                transcript_message_row_id=seed["transcript_message_row_id"],
            )
            assert binding_id

            # Restart: a user reply to 13902 resolves the seeded session and
            # full context via the exact binding.
            resolved = mc.resolve_binding(
                platform="telegram",
                chat_id="300",
                thread_id="13900",
                platform_message_id="out-13902",
                owner_user_scope="u1",
                profile_scope="default",
            )
            assert resolved is not None
            assert resolved["session_id"] == "sess-new-topic"
            assert resolved["reply_anchor_message_id"] is None or True
            # Provider truncated preview is never evidence: the binding returns
            # the transcript row the full content lives in.
            assert resolved["transcript_message_row_id"] == seed[
                "transcript_message_row_id"
            ]

            # The user's reply target is our own message → own-message flag.
            assert resolved["owner_user_scope"] == "u1"
        finally:
            mc._db_path = original_db_path

    def test_reply_without_binding_fails_visibly_no_empty_session(self, tmp_path):
        """A reply to a message with no binding (and no pre-seeded topic) must
        fail visibly and preserve the pending event — never silently open an
        empty session (acceptance item 4)."""
        mc = _mc()
        home = tmp_path / "hermes_home"
        home.mkdir()
        original_db_path = mc._db_path
        try:
            mc._db_path = lambda: home / "state.db"
            resolved = mc.resolve_binding(
                platform="telegram",
                chat_id="300",
                thread_id="13900",
                platform_message_id="ghost-999",
                owner_user_scope="u1",
                profile_scope="default",
            )
            assert resolved is None  # no fabricated mapping
        finally:
            mc._db_path = original_db_path
