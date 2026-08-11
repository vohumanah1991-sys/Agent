"""GatewayRunner / adapter E2E contract for restart/reply continuity.

Follow-up to the L3 security review (t_b07f4023): the continuity primitives
must be exercised through the REAL production paths — GatewayRunner ingress
journaling, startup replay, reply-binding resolution, and the guarded
owner-generation transitions — not only as direct primitives.

Proven here:

- authorization-scoped replay: the startup sweep only dispatches events whose
  owner is still authorized under the current allowlist;
- forged / wrong reply IDs fail closed: a reply to a message bound to another
  owner/profile resolves nothing and never restores a foreign thread;
- owner-generation races cannot commit/stage/complete: a stale worker (older
  process-start generation) cannot advance a newer claimant's event through
  model-commit, delivery staging, ambiguity, or completion;
- no prompt/body leaks appear in diagnostics: continuity_status() and the
  diagnostics rows never contain message bodies, reply previews, or chat/user
  ids in clear.

Every test uses a temp HERMES_HOME (no live profile/provider/state.db).
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from gateway.config import Platform
from gateway.platforms.base import MessageEvent, MessageType
from gateway.run import _AGENT_PENDING_SENTINEL
from gateway.session import SessionSource
from tests.gateway.restart_test_helpers import (
    RestartTestAdapter,
    make_restart_runner,
    make_restart_source,
)


def _mc():
    import gateway.message_continuity as mc  # noqa: PLC0415

    return mc


@pytest.fixture(autouse=True)
def _fresh_db(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    mc = _mc()
    monkeypatch.setattr(mc, "_db_path", lambda: home / "state.db")
    yield home / "state.db"


def _event(text="hello", *, chat_id="100", thread_id=None, user_id="u1",
           message_id="m-1", reply_to_message_id=None, reply_to_is_own_message=False,
           reply_to_text=None):
    return MessageEvent(
        text=text,
        message_type=MessageType.TEXT,
        source=SessionSource(
            platform=Platform.TELEGRAM,
            chat_id=chat_id,
            chat_type="dm",
            user_id=user_id,
            thread_id=thread_id,
        ),
        user_id=user_id,
        message_id=message_id,
        reply_to_message_id=reply_to_message_id,
        reply_to_text=reply_to_text,
        reply_to_is_own_message=reply_to_is_own_message,
    )


# ---------------------------------------------------------------------------
# Ingress journaling through the real runner path
# ---------------------------------------------------------------------------


class TestRunnerIngressJournal:
    def test_handle_message_journals_and_claims_with_owner(self):
        """``GatewayRunner._journal_inbound_event`` (the live ingress hook)
        admits + claims the accepted event and stashes the owner stamp that
        every later transition must match."""
        runner, adapter = make_restart_runner()
        source = make_restart_source(chat_id="200")
        session_key = runner._session_key_for_source(source)
        event = _event(chat_id="200", message_id="m-9")

        runner._journal_inbound_event(event, source, session_key)

        key = getattr(event, "_continuity_event_key", None)
        assert key, "ingress must stash the journal event key"
        row = _mc().get_event(key)
        assert row is not None
        assert row["state"] == "claimed"
        assert row["owner_pid"] == getattr(event, "_continuity_owner_pid", None)
        assert row["owner_started_at"] == getattr(
            event, "_continuity_owner_started_at", None
        )

    def test_internal_and_replay_events_never_rejournaled(self):
        mc = _mc()
        runner, adapter = make_restart_runner()
        source = make_restart_source(chat_id="201")
        session_key = runner._session_key_for_source(source)

        internal = _event(chat_id="201", message_id="m-i")
        internal.internal = True
        runner._journal_inbound_event(internal, source, session_key)
        assert not hasattr(internal, "_continuity_event_key")

        replay = _event(chat_id="201", message_id="m-r")
        replay._hermes_journal_replay = True
        runner._journal_inbound_event(replay, source, session_key)
        assert not hasattr(replay, "_continuity_event_key")


class TestLiveIngressDispatch:
    """Drive the REAL ``_handle_message`` pipeline (the production ingress)
    with the agent turn stubbed, proving journal admit → claim → model-commit
    all fire on the live path and complete the row."""

    @pytest.mark.asyncio
    async def test_live_dispatch_journals_commits_and_completes(self):
        mc = _mc()
        runner, adapter = make_restart_runner()

        # Stub the session slot machinery the runner needs around the turn.
        from gateway.session_state import SessionState

        runner._session_state = lambda key: SessionState()
        runner._persist_active_agents = lambda: None
        runner._begin_session_run_generation = lambda key: 1
        runner._release_running_agent_state = lambda key: None
        runner._clear_durable_active_turn = AsyncMock()
        runner._restore_moa_one_shot = lambda event, key: None
        runner._restore_pending_one_turn_model_override = lambda key: None
        runner._release_turn_lease = lambda key, gen: None

        async def _fake_agent(event, source, quick_key, run_generation):
            # Simulate the agent turn producing a committed response.
            return "live response"

        runner._handle_message_with_agent = _fake_agent
        # The goal-continuation hook needs the session store.
        _async_store = MagicMock()
        _async_store.get_or_create_session = AsyncMock(
            return_value=SimpleNamespace(
                session_key="sk-live", session_id="sess-live"
            )
        )
        runner._async_session_store = _async_store
        runner._post_turn_goal_continuation = AsyncMock()

        source = make_restart_source(chat_id="202")
        event = _event("live ingress text", chat_id="202", message_id="m-live")
        # Disable the estop/drain/lobby gates that would early-return.
        runner._external_drain_active = False
        runner._is_user_authorized = lambda source: True

        result = await runner._handle_message(event)

        assert result == "live response"
        key = getattr(event, "_continuity_event_key", None)
        assert key, "live ingress must journal the event"
        row = mc.get_event(key)
        assert row is not None
        # The model-commit hook ran on the live path (owner-guarded).
        assert row["state"] in ("model_committed", "delivery_pending")
        assert row["transcript_user_row_id"] is None  # nullable live path
        # The event still carries the owner stamp for the outbound path.
        assert getattr(event, "_continuity_owner_pid", None) is not None

    @pytest.mark.asyncio
    async def test_duplicate_claim_loser_is_not_dispatched(self):
        """A second gateway process/provider redelivery that loses the durable
        event claim must not invoke the model for the same platform event."""
        mc = _mc()
        runner, adapter = make_restart_runner()

        from gateway.session_state import SessionState

        runner._session_state = lambda key: SessionState()
        runner._persist_active_agents = lambda: None
        runner._begin_session_run_generation = lambda key: 1
        runner._release_running_agent_state = lambda key: None
        runner._clear_durable_active_turn = AsyncMock()
        runner._restore_moa_one_shot = lambda event, key: None
        runner._restore_pending_one_turn_model_override = lambda key: None
        runner._release_turn_lease = lambda key, gen: None
        runner._external_drain_active = False
        runner._is_user_authorized = lambda source: True
        runner._post_turn_goal_continuation = AsyncMock()

        agent_runs: list[str] = []

        async def _fake_agent(event, source, quick_key, run_generation):
            agent_runs.append(event.text)
            return "duplicate response"

        runner._handle_message_with_agent = _fake_agent
        source = make_restart_source(chat_id="202-duplicate")
        event = _event(
            "deliver exactly once",
            chat_id="202-duplicate",
            message_id="m-duplicate",
        )
        session_key = runner._session_key_for_source(source)
        key, inserted = mc.admit_event(
            event,
            session_key=session_key,
            profile_scope="default",
            sender_scope="u1",
        )
        assert inserted is True
        assert mc.claim_event(
            key,
            owner_pid=111,
            owner_started_at=1,
            lease_expires_at=time.time() + 60,
        ) is True

        result = await runner._handle_message(event)

        assert result is None
        assert agent_runs == []
        row = mc.get_event(key)
        assert row["owner_pid"] == 111
        assert row["state"] == "claimed"

    @pytest.mark.asyncio
    async def test_rewritten_event_mirrors_continuity_to_original(self):
        """The plugin rewrite path replaces the event object; the continuity
        identity must be mirrored back to the ORIGINAL object the adapter
        still holds (otherwise a rewritten turn could replay as duplicate)."""
        runner, adapter = make_restart_runner()
        from gateway.session_state import SessionState

        runner._session_state = lambda key: SessionState()
        runner._persist_active_agents = lambda: None
        runner._begin_session_run_generation = lambda key: 1
        runner._release_running_agent_state = lambda key: None
        runner._clear_durable_active_turn = AsyncMock()
        runner._restore_moa_one_shot = lambda event, key: None
        runner._restore_pending_one_turn_model_override = lambda key: None
        runner._release_turn_lease = lambda key, gen: None
        _async_store = MagicMock()
        _async_store.get_or_create_session = AsyncMock(
            return_value=SimpleNamespace(
                session_key="sk-rewrite", session_id="sess-rewrite"
            )
        )
        runner._async_session_store = _async_store
        runner._post_turn_goal_continuation = AsyncMock()
        runner._external_drain_active = False
        runner._is_user_authorized = lambda source: True
        runner._invoke_pre_gateway_hooks = None

        source = make_restart_source(chat_id="203")
        original = _event("original text", chat_id="203", message_id="m-rew")
        # Simulate the pre_gateway_dispatch rewrite: a NEW event object flows
        # into the turn while the adapter keeps the original.
        rewritten = dataclasses.replace(original, text="rewritten text")
        rewritten.source = source

        async def _fake_agent(event, source, quick_key, run_generation):
            return "response"

        runner._handle_message_with_agent = _fake_agent
        # Patch the hook path so the runner's event becomes the rewritten one.
        from hermes_cli import lifecycle as _lifecycle_mod

        original_hook = _lifecycle_mod.invoke_hook

        def _fake_hook(name, **kwargs):
            if name == "pre_gateway_dispatch":
                return [{"action": "rewrite", "text": "rewritten text"}]
            return []

        try:
            _lifecycle_mod.invoke_hook = _fake_hook
            result = await runner._handle_message(original)
        finally:
            _lifecycle_mod.invoke_hook = original_hook

        assert result == "response"
        # The ORIGINAL object (what the adapter holds) carries the identity.
        assert getattr(original, "_continuity_event_key", None), (
            "continuity identity must be mirrored back to the original event"
        )
        assert getattr(original, "_continuity_owner_pid", None) is not None
        # The journaled row exists and the rewritten text was journaled
        # (that is the text the agent actually saw).
        mc = _mc()
        row = mc.get_event(original._continuity_event_key)
        assert row is not None
        payload = json.loads(row["payload_json"])
        assert payload["text"] == "rewritten text"


# ---------------------------------------------------------------------------
# Authorization-scoped replay (sweep through the real runner method)
# ---------------------------------------------------------------------------


class TestAuthorizationScopedReplay:
    async def _runner_with_sweep(self):
        mc = _mc()
        runner, adapter = make_restart_runner()
        # Bind the runner pieces _replay_continuity_events touches.
        runner._adapter_for_source = lambda source: adapter
        runner._session_state = lambda key: SimpleNamespace(
            turn=SimpleNamespace(agent=None, started_ts=None)
        )
        # Capture what the startup replay actually dispatches.
        dispatched: list[MessageEvent] = []

        async def _capture(adapter_arg, event, session_key):
            dispatched.append(event)

        runner._run_startup_resume_event = _capture
        runner._is_user_authorized = lambda source: source.user_id == "u1"
        return runner, adapter, dispatched

    @pytest.mark.asyncio
    async def test_sweep_replays_only_authorized_events(self):
        """Authorization-scoped replay: an event whose owner was removed from
        the allowlist stays in the journal; only still-authorized owners are
        replayed after restart."""
        mc = _mc()
        runner, adapter, dispatched = await self._runner_with_sweep()
        source_a = make_restart_source(chat_id="300")
        source_b = make_restart_source(chat_id="301")
        event_a = _event(chat_id="300", user_id="u1", message_id="m-auth")
        event_b = _event(chat_id="301", user_id="u9", message_id="m-revoked")

        # Journal both exactly as the live ingress does (no claim yet — the
        # sweep claims them).
        key_a, _ = mc.admit_event(
            event_a, session_key=runner._session_key_for_source(source_a),
            profile_scope="default", sender_scope="u1",
        )
        key_b, _ = mc.admit_event(
            event_b, session_key=runner._session_key_for_source(source_b),
            profile_scope="default", sender_scope="u9",
        )

        replayed = await runner._replay_continuity_events()
        # Let the spawned replay task actually run (create_task is scheduled).
        await asyncio.sleep(0)

        assert replayed == 1, "only the authorized event may be replayed"
        assert len(dispatched) == 1
        assert dispatched[0].message_id == "m-auth"
        assert getattr(dispatched[0], "_hermes_journal_replay", False) is True
        # The revoked owner's event must remain untouched in the journal.
        row_b = mc.get_event(key_b)
        assert row_b["state"] in ("accepted", "claimed")
        assert row_b["owner_pid"] is None or row_b["state"] != "accepted"
        # The authorized event is now claimed by this process (dispatched once).
        assert mc.get_event(key_a)["state"] == "claimed"

    @pytest.mark.asyncio
    async def test_replay_carries_exact_payload_not_blank_turn(self):
        """The replayed event is the durable payload — never a blank synthetic
        user turn (plan §2.5)."""
        mc = _mc()
        runner, adapter, dispatched = await self._runner_with_sweep()
        source = make_restart_source(chat_id="302")
        original = _event(
            chat_id="302", message_id="m-exact",
            reply_to_message_id="r-7", reply_to_is_own_message=True,
            reply_to_text="provider truncated preview",
        )
        mc.admit_event(
            original, session_key=runner._session_key_for_source(source),
            profile_scope="default", sender_scope="u1",
        )
        replayed = await runner._replay_continuity_events()
        await asyncio.sleep(0)
        assert replayed == 1
        event = dispatched[0]
        assert event.text == "hello"
        assert event.message_id == "m-exact"
        assert event.reply_to_message_id == "r-7"
        assert event.reply_to_is_own_message is True
        assert not getattr(event, "internal", False)


# ---------------------------------------------------------------------------
# Forged / wrong reply IDs fail closed (runner reply-resolution)
# ---------------------------------------------------------------------------


class TestForgedReplyFailClosed:
    def _bind(self, mc, *, owner="u1", profile="default", thread="t5",
              platform_message_id="out-42"):
        mc.create_binding(
            platform="telegram",
            chat_id="100",
            thread_id=thread,
            platform_message_id=platform_message_id,
            profile_scope=profile,
            owner_user_scope=owner,
            session_key="agent:main:telegram:thread:100:t5",
            session_id="sess-bound",
            transcript_message_row_id=8,
            source_event_key=None,
            delivery_kind="reply",
            segment_index=0,
            content_sha256="abc",
            reply_anchor_message_id=None,
        )

    async def _resolve(self, event):
        runner, adapter = make_restart_runner()
        await runner._resolve_continuity_reply(event, event.source)
        return event

    @pytest.mark.asyncio
    async def test_owner_mismatch_fails_closed(self):
        """A reply to a message bound to another owner resolves nothing: no
        binding attached, no foreign thread restored (isolation)."""
        mc = _mc()
        self._bind(mc, owner="u1", thread="t5")
        event = await self._resolve(_event(
            chat_id="100", thread_id=None, user_id="u2",
            message_id="m-in", reply_to_message_id="out-42",
            reply_to_is_own_message=True,
        ))
        assert not hasattr(event, "_continuity_reply_binding")
        assert event.source.thread_id is None  # never restored foreign thread

    @pytest.mark.asyncio
    async def test_profile_mismatch_fails_closed(self):
        mc = _mc()
        self._bind(mc, owner="u1", profile="work", thread="t5")
        event = await self._resolve(_event(
            chat_id="100", thread_id=None, user_id="u1",
            message_id="m-in", reply_to_message_id="out-42",
            reply_to_is_own_message=True,
        ))
        assert not hasattr(event, "_continuity_reply_binding")
        assert event.source.thread_id is None

    @pytest.mark.asyncio
    async def test_unknown_reply_id_fails_closed(self):
        """A reply to a message that was never bound (ghost id) resolves
        nothing — never an invented/foreign session."""
        mc = _mc()
        event = await self._resolve(_event(
            chat_id="100", thread_id=None, user_id="u1",
            message_id="m-in", reply_to_message_id="ghost-999",
            reply_to_is_own_message=True,
        ))
        assert not hasattr(event, "_continuity_reply_binding")
        assert event.source.thread_id is None

    @pytest.mark.asyncio
    async def test_matching_reply_restores_bound_thread(self):
        """Legit owner+profile+message-id reply resolves and restores the
        bound thread so the reply joins the seeded session (lobby case)."""
        mc = _mc()
        self._bind(mc, owner="u1", thread="t5")
        event = await self._resolve(_event(
            chat_id="100", thread_id=None, user_id="u1",
            message_id="m-in", reply_to_message_id="out-42",
            reply_to_is_own_message=True,
        ))
        assert getattr(event, "_continuity_reply_binding", None) is not None
        assert event._continuity_reply_binding["session_id"] == "sess-bound"
        assert event.source.thread_id == "t5"

    @pytest.mark.asyncio
    async def test_non_own_reply_never_resolved(self):
        """Replies to someone else's message are never binding-resolved."""
        mc = _mc()
        self._bind(mc, owner="u1", thread="t5")
        event = await self._resolve(_event(
            chat_id="100", thread_id=None, user_id="u1",
            message_id="m-in", reply_to_message_id="out-42",
            reply_to_is_own_message=False,
        ))
        assert not hasattr(event, "_continuity_reply_binding")
        assert event.source.thread_id is None


# ---------------------------------------------------------------------------
# Owner-generation races cannot commit/stage/complete
# ---------------------------------------------------------------------------


class TestOwnerGenerationRace:
    def _admit_claim(self, mc, owner_pid, started_at):
        key, _ = mc.admit_event(
            _event(message_id="m-race"), session_key="sk",
            profile_scope="default", sender_scope="u1",
        )
        assert mc.claim_event(
            key, owner_pid=owner_pid, owner_started_at=started_at,
            lease_expires_at=time.time() + 60,
        )
        return key

    def test_stale_generation_cannot_commit_stage_or_ambiguous(self):
        """A stale recovery worker (old generation) claiming after a newer
        claim must not advance the event through ANY owner-sensitive
        transition (review t_b07f4023 finding #1)."""
        mc = _mc()
        key = self._admit_claim(mc, owner_pid=111, started_at=1)
        # Newer generation takes over (same live process, new run).
        assert mc.claim_event(
            key, owner_pid=111, owner_started_at=2,
            lease_expires_at=time.time() + 60,
        )

        assert mc.mark_model_committed(
            key, owner_pid=111, owner_started_at=1,
            transcript_user_row_id=7, transcript_assistant_row_id=8,
        ) is False, "stale worker must not mark model-committed"
        assert mc.stage_delivery(
            key, owner_pid=111, owner_started_at=1, obligation_id="ob-1",
        ) is False, "stale worker must not stage delivery"
        assert mc.mark_ambiguous(
            key, owner_pid=111, owner_started_at=1,
        ) is False, "stale worker must not mark ambiguous"
        assert mc.complete_event(
            key, owner_pid=111, owner_started_at=1,
        ) is False, "stale worker must not complete"
        assert mc.get_event(key)["state"] == "claimed"
        assert mc.get_event(key)["owner_started_at"] == 2

    def test_current_owner_can_advance_after_stale_attempts(self):
        """The legitimate claimant still advances after stale attempts are
        rejected — the guards never brick the real worker."""
        mc = _mc()
        key = self._admit_claim(mc, owner_pid=222, started_at=1)
        assert mc.claim_event(
            key, owner_pid=222, owner_started_at=2,
            lease_expires_at=time.time() + 60,
        )
        # Stale attempts fail...
        assert mc.mark_model_committed(
            key, owner_pid=222, owner_started_at=1,
            transcript_user_row_id=7, transcript_assistant_row_id=8,
        ) is False
        # ...but the real owner advances normally.
        assert mc.mark_model_committed(
            key, owner_pid=222, owner_started_at=2,
            transcript_user_row_id=7, transcript_assistant_row_id=8,
        ) is True
        assert mc.stage_delivery(
            key, owner_pid=222, owner_started_at=2, obligation_id="ob-1",
        ) is True
        assert mc.complete_event(key, owner_pid=222, owner_started_at=2) is True
        assert mc.get_event(key)["state"] == "completed"

    def test_unclaimed_rows_remain_terminalizable(self):
        """Unclaimed (never-owned) rows can still be cancelled/completed with
        a NULL owner stamp — there is no owner to violate; NULL-tolerant CAS
        preserved. A non-NULL stamp must NOT match an unclaimed row (fail
        closed: it would claim ownership it never held)."""
        mc = _mc()
        key, _ = mc.admit_event(
            _event(message_id="m-unclaimed"), session_key="sk",
            profile_scope="default", sender_scope="u1",
        )
        # A concrete owner stamp does not match a NULL-owner row.
        assert mc.mark_cancelled(
            key, owner_pid=999999999, owner_started_at=1
        ) is False
        assert mc.get_event(key)["state"] == "accepted"
        # The NULL-tolerant path (no claimant) still terminalizes.
        assert mc.mark_cancelled(key, owner_pid=None, owner_started_at=None) is True
        assert mc.get_event(key)["state"] == "cancelled"


# ---------------------------------------------------------------------------
# No prompt/body leaks in diagnostics
# ---------------------------------------------------------------------------


class TestDiagnosticsNoLeakE2E:
    def test_runner_ingress_to_completion_leaves_no_bodies(self):
        """Full lifecycle through the real ingress/outbound transitions leaves
        the status surface and diagnostics rows body-free."""
        mc = _mc()
        runner, adapter = make_restart_runner()
        source = make_restart_source(chat_id="777")
        session_key = runner._session_key_for_source(source)
        event = _event("TOP-SECRET-PROMPT-77", chat_id="777", message_id="m-77")

        runner._journal_inbound_event(event, source, session_key)
        key = event._continuity_event_key
        owner = (event._continuity_owner_pid, event._continuity_owner_started_at)

        # Simulate the outbound path exactly as the adapter does: mark the
        # model committed (runner does this after the turn), stage before
        # send, then bind on ACK and complete with the same owner stamp.
        assert mc.mark_model_committed(
            key, owner_pid=owner[0], owner_started_at=owner[1],
            transcript_user_row_id=None, transcript_assistant_row_id=None,
        ) is True
        assert mc.stage_delivery(
            key, owner_pid=owner[0], owner_started_at=owner[1],
            obligation_id="ob-77",
        ) is True
        mc.create_binding(
            platform="telegram", chat_id="777", thread_id="",
            platform_message_id="out-77", profile_scope="default",
            owner_user_scope="u1", session_key=session_key,
            session_id="sess-77", transcript_message_row_id=8,
            source_event_key=key, delivery_kind="reply", segment_index=0,
            content_sha256="deadbeef", reply_anchor_message_id=None,
        )
        assert mc.complete_event(
            key, owner_pid=owner[0], owner_started_at=owner[1]
        ) is True

        status_blob = json.dumps(mc.continuity_status())
        for forbidden in (
            "TOP-SECRET-PROMPT-77", "m-77", "u1", "777", "sess-77",
            "deadbeef", "ob-77",
        ):
            assert forbidden not in status_blob, (
                f"continuity_status leaked {forbidden!r}"
            )
        # Diagnostic rows carry only hashed scope / key prefixes.
        with mc._connect() as conn:  # noqa: SLF001
            rows = conn.execute(
                "SELECT kind, event_prefix, scope_hash FROM "
                "gateway_continuity_diagnostics"
            ).fetchall()
        assert rows, "lifecycle must record diagnostics"
        for row in rows:
            if row["event_prefix"]:
                assert len(row["event_prefix"]) == 8
            assert "TOP-SECRET" not in str(row["kind"])
