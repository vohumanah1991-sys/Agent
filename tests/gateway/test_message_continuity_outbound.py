"""Failing-first contract: outbound visible-delivery bindings — every confirmed
agent-owned visible platform message binds to the exact Hermes session and
transcript row from which its context is recovered.

Contract source: approved L3 plan
``/private/tmp/dev-hermes-restart-message-continuity-plan-20260811.md`` (base
``c0106e50e7ecedb3ce34e785d949725dc4e0e457``). This file pins §3 (outbound
bindings), matrix items 8 (outbound binding), 11 (isolation negatives), and 12
(streaming/multi-message/media):

- one delivery binding per qualified outbound platform message ID;
- binding transaction on definitive ACK (message_id required; success without
  message_id is delivered-unbound, never restart-exact);
- reply resolution: exact platform+chat+thread+message-id; owner/profile
  compatibility; thread-less fallback only when exactly one binding matches;
  mismatch fails closed and never opens a foreign empty session;
- provider truncated preview is never evidence — full transcript content is
  loaded from the bound row;
- streaming: progressive edits bind only the FINAL message; overflow segments
  all reference one assistant row; progress/ephemeral bubbles excluded;
- media: stable visible media IDs bind; missing IDs diagnose unbound.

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


def _source_event_key(mc, message_id="in-1"):
    return mc.compute_event_key(
        profile_scope="default", platform="telegram", chat_id="100",
        thread_id="", sender_scope="u1", platform_message_id=message_id,
    )


def _create_binding(mc, **overrides):
    kw = dict(
        platform="telegram",
        chat_id="100",
        thread_id="",
        platform_message_id="out-42",
        profile_scope="default",
        owner_user_scope="u1",
        session_key="agent:main:telegram:dm:100",
        session_id="sess-1",
        transcript_message_row_id=8,
        source_event_key=_source_event_key(mc),
        delivery_kind="reply",
        segment_index=0,
        content_sha256="abc123",
        reply_anchor_message_id=None,
    )
    kw.update(overrides)
    return mc.create_binding(**kw)


# ---------------------------------------------------------------------------
# Binding write boundary (matrix item 8, §3.2)
# ---------------------------------------------------------------------------


class TestBindingWrite:
    def test_confirmed_send_stores_qualified_binding(self):
        mc = _mc()
        binding_id = _create_binding(mc)
        assert binding_id
        binding = mc.get_binding(binding_id)
        assert binding["platform"] == "telegram"
        assert binding["chat_id"] == "100"
        assert binding["platform_message_id"] == "out-42"
        assert binding["session_id"] == "sess-1"
        assert binding["transcript_message_row_id"] == 8
        assert binding["source_event_key"]
        assert binding["content_sha256"] == "abc123"

    def test_binding_never_duplicates_message_body(self):
        """The binding table references the transcript row; it must not carry a
        second copy of the message body (plan §3.1)."""
        mc = _mc()
        binding_id = _create_binding(mc)
        binding = mc.get_binding(binding_id)
        blob = str(dict(binding))
        assert "the full reply text" not in blob
        assert "content" not in binding or binding["content"] is None

    def test_duplicate_outbound_message_id_upserts_single_binding(self):
        """One delivery binding per qualified outbound platform message ID
        (exactly-once binding, matrix item 5 applies outbound too)."""
        mc = _mc()
        first = _create_binding(mc)
        second = _create_binding(mc, session_id="sess-2")
        assert first == second  # same qualified message id → same binding row
        with mc._connect() as conn:  # noqa: SLF001
            count = conn.execute(
                "SELECT COUNT(*) FROM gateway_delivery_bindings "
                "WHERE platform='telegram' AND chat_id='100' "
                "AND thread_id='' AND platform_message_id='out-42'"
            ).fetchone()[0]
        assert count == 1

    def test_success_without_message_id_is_never_restart_exact(self):
        """A SendResult(success=True) with no message_id becomes
        delivered-unbound/ambiguous — it must not be advertised as
        restart-exact (plan §3.2)."""
        mc = _mc()
        result = mc.record_delivered_unbound(
            platform="telegram",
            chat_id="100",
            thread_id="",
            session_key="agent:main:telegram:dm:100",
            session_id="sess-1",
            source_event_key=_source_event_key(mc),
        )
        assert result["state"] == "delivered-unbound"
        assert "message_id" in result["diagnostic"] or "message_id" in str(result)


# ---------------------------------------------------------------------------
# Reply resolution (matrix item 8, §3.3)
# ---------------------------------------------------------------------------


class TestReplyResolution:
    def test_exact_binding_resolves_session_and_transcript(self):
        mc = _mc()
        _create_binding(mc)
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is not None
        assert resolved["session_id"] == "sess-1"
        assert resolved["transcript_message_row_id"] == 8
        assert resolved["session_key"] == "agent:main:telegram:dm:100"

    def test_truncated_provider_preview_is_never_evidence(self):
        """Reply resolution returns the bound transcript row, not Telegram's
        truncated reply preview. The plan (§3.3) forbids provider preview text,
        text matching, latest-session heuristics, or chat-only lookup."""
        mc = _mc()
        binding_id = _create_binding(mc)
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved["binding_id"] == binding_id
        # The resolved payload must reference the FULL transcript content
        # holder — the same row id the deliverable was bound to.
        assert resolved["transcript_message_row_id"] == 8

    def test_thread_less_fallback_only_with_exactly_one_binding(self):
        """When the inbound thread is missing/lobby-shaped, platform+chat+
        message-id fallback is allowed only if exactly one binding exists and
        owner/profile match; ambiguous matches fail closed (§3.3)."""
        mc = _mc()
        _create_binding(mc, thread_id="t5")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id=None,  # lobby-shaped inbound
            platform_message_id="out-42",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is not None
        assert resolved["thread_id"] == "t5"  # binding's thread restored

    def test_thread_less_fallback_fails_closed_when_ambiguous(self):
        """Two bindings with the same platform message id in different threads
        make a thread-less lookup ambiguous → fail closed, no session switch."""
        mc = _mc()
        _create_binding(mc, thread_id="t5", platform_message_id="out-dup")
        _create_binding(mc, thread_id="t6", platform_message_id="out-dup")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id=None,
            platform_message_id="out-dup",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is None

    def test_owner_mismatch_fails_closed(self):
        """Wrong user in a per-user session must never bind (isolation)."""
        mc = _mc()
        _create_binding(mc, owner_user_scope="u1")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u2",  # different user
            profile_scope="default",
        )
        assert resolved is None

    def test_profile_mismatch_fails_closed(self):
        mc = _mc()
        _create_binding(mc, profile_scope="work")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u1",
            profile_scope="default",  # different profile scope
        )
        assert resolved is None


# ---------------------------------------------------------------------------
# Isolation negatives (matrix item 11)
# ---------------------------------------------------------------------------


class TestIsolationNegatives:
    def test_same_message_id_never_crosses_platform(self):
        mc = _mc()
        _create_binding(mc, platform="telegram", platform_message_id="shared-1")
        resolved = mc.resolve_binding(
            platform="slack",
            chat_id="100",
            thread_id="",
            platform_message_id="shared-1",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is None

    def test_same_message_id_never_crosses_chat(self):
        mc = _mc()
        _create_binding(mc, chat_id="100", platform_message_id="shared-2")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="999",
            thread_id="",
            platform_message_id="shared-2",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is None

    def test_same_message_id_never_crosses_thread(self):
        mc = _mc()
        _create_binding(mc, thread_id="t5", platform_message_id="shared-3")
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="t6",
            platform_message_id="shared-3",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is None

    def test_wrong_chat_or_topic_never_opens_foreign_session(self):
        """A mismatch leaves the event pending/unrecoverable with a scoped
        diagnostic; it must not open a foreign empty session (plan §3.3)."""
        mc = _mc()
        _create_binding(mc)
        outcome = mc.resolve_reply_outcome(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert outcome["resolved"] is True
        assert outcome["session_id"] == "sess-1"
        # A wrong-scope reply resolves nothing and reports a scoped mismatch.
        mismatch = mc.resolve_reply_outcome(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            owner_user_scope="u9",
            profile_scope="default",
        )
        assert mismatch["resolved"] is False
        assert "mismatch" in mismatch["diagnostic"].lower()


# ---------------------------------------------------------------------------
# Streaming / multi-message / media (matrix item 12, §3.2)
# ---------------------------------------------------------------------------


class TestStreamingAndMedia:
    def test_progressive_edits_bind_only_final_message(self):
        """StreamConsumer progressive edits update the same pending binding;
        only the FINAL content is bound as continuable."""
        mc = _mc()
        pending = mc.create_pending_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            profile_scope="default",
            owner_user_scope="u1",
            session_key="agent:main:telegram:dm:100",
            session_id="sess-1",
            source_event_key=_source_event_key(mc),
        )
        mc.update_pending_binding(pending["binding_id"], content_sha256="draft1")
        mc.update_pending_binding(pending["binding_id"], content_sha256="draft2")
        mc.finalize_binding(
            pending["binding_id"],
            platform_message_id="out-final-9",
            transcript_message_row_id=8,
        )
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-final-9",
            owner_user_scope="u1",
            profile_scope="default",
        )
        assert resolved is not None
        assert resolved["content_sha256"] == "draft2"  # final only
        # Draft message ids must not resolve as continuable.
        assert mc.resolve_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-draft-1",
            owner_user_scope="u1",
            profile_scope="default",
        ) is None

    def test_overflow_segments_all_bind_one_assistant_row(self):
        """Overflow/multi-message segments each bind to the SAME final
        assistant transcript row, so replying to any segment resolves the full
        response."""
        mc = _mc()
        for idx, mid in enumerate(("seg-1", "seg-2", "seg-3")):
            _create_binding(mc, platform_message_id=mid, segment_index=idx)
        for mid in ("seg-1", "seg-2", "seg-3"):
            resolved = mc.resolve_binding(
                platform="telegram",
                chat_id="100",
                thread_id="",
                platform_message_id=mid,
                owner_user_scope="u1",
                profile_scope="default",
            )
            assert resolved["transcript_message_row_id"] == 8

    def test_media_with_stable_id_binds(self):
        mc = _mc()
        binding_id = _create_binding(mc, platform_message_id="media-1")
        assert binding_id

    def test_media_without_stable_id_diagnoses_unbound(self):
        """Media/attachment IDs are bound only when the adapter returns a stable
        visible message id; otherwise diagnose unbound — never invent identity
        (plan §3.2)."""
        mc = _mc()
        result = mc.record_delivered_unbound(
            platform="telegram",
            chat_id="100",
            thread_id="",
            session_key="agent:main:telegram:dm:100",
            session_id="sess-1",
            source_event_key=_source_event_key(mc),
            reason="media-no-stable-id",
        )
        assert result["state"] == "delivered-unbound"
        assert "media" in (result.get("diagnostic") or "").lower()
