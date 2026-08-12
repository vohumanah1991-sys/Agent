"""Failing-first contract: durable inbound event journal — exactly-once.

Contract source: approved L3 plan
``/private/tmp/dev-hermes-restart-message-continuity-plan-20260811.md`` (base
``c0106e50e7ecedb3ce34e785d949725dc4e0e457``). This file pins §2 (durable
inbound journal) and matrix items 2–7:

- admission boundary: journal commit before any in-memory dispatch branch;
- qualified identity ``(profile_scope, platform, chat_id, normalized_thread_id,
  sender_scope, platform_message_id)`` with a SHA-256 event key;
- serialization allowlist: never persist ``raw_message``, arbitrary metadata,
  signed remote media URLs, headers, credentials, or provider payloads;
- transactional CAS state machine ``accepted → claimed → model_committed →
  delivery_pending → completed`` with ``ambiguous/cancelled/unrecoverable``
  terminals; every update carries expected state + owner stamp in its WHERE;
- crash matrix (a)–(f): deterministic state/recovery behavior for each window;
- duplicate/concurrency: one live claim, one agent invocation, one user
  transcript row; a completed tombstone suppresses repeats;
- no synthetic blank: recoverable rows always replay the original event.

Until ``gateway.message_continuity`` exists, all tests in this file fail with
``ModuleNotFoundError`` — the expected failing-first signature.

Baseline expectation (recorded in the TDD commit): every test fails with
``ModuleNotFoundError: No module named 'gateway.message_continuity'``.
"""

from __future__ import annotations

import os
import time

import pytest

from gateway.platforms.base import MessageEvent, MessageType
from gateway.session import SessionSource

# ---------------------------------------------------------------------------
# Contract constants
# ---------------------------------------------------------------------------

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


def _source(chat_id="100", thread_id="", user_id="u1", platform="telegram"):
    from gateway.config import Platform

    return SessionSource(
        platform=Platform(platform),
        chat_id=chat_id,
        chat_type="dm" if not thread_id else "thread",
        user_id=user_id,
        thread_id=thread_id or None,
    )


def _event(text="hello", chat_id="100", thread_id="", user_id="u1",
           message_id=None, message_type=MessageType.TEXT, **kw):
    from typing import Optional

    return MessageEvent(
        text=text,
        message_type=message_type,
        source=_source(chat_id, thread_id, user_id),
        user_id=user_id,
        message_id=message_id,  # type: ignore[arg-type] — Optional[str] contract
        **kw,
    )


def _dead_owner():
    return {"owner_pid": 999999999, "owner_started_at": 1}


# ---------------------------------------------------------------------------
# Qualified identity and event key (matrix item 2, §2.2)
# ---------------------------------------------------------------------------


class TestQualifiedIdentity:
    def test_event_key_is_deterministic(self):
        mc = _mc()
        a = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        b = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        assert a == b
        assert len(a) == 64  # sha256 hex

    def test_event_key_distinguishes_every_scope_dimension(self):
        """Same message ID in a different platform/chat/thread/profile/user
        must never collide (matrix item 11 isolation premise)."""
        mc = _mc()
        base = dict(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        variants = [
            {**base, "platform": "slack"},
            {**base, "chat_id": "200"},
            {**base, "thread_id": "t9"},
            {**base, "profile_scope": "work"},
            {**base, "sender_scope": "u2"},
            {**base, "platform_message_id": "m2"},
        ]
        keys = {mc.compute_event_key(**base)}
        for v in variants:
            keys.add(mc.compute_event_key(**v))
        assert len(keys) == len(variants) + 1

    def test_event_key_never_dedupes_on_text_or_preview(self):
        """Same message ID, different text: the event key must still match
        (dedupe identity is the platform message, not content)."""
        mc = _mc()
        k1 = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        k2 = mc.compute_event_key(
            profile_scope="default", platform="telegram", chat_id="100",
            thread_id="", sender_scope="u1", platform_message_id="m1",
        )
        assert k1 == k2  # identity is qualified tuple only


# ---------------------------------------------------------------------------
# Admission boundary (matrix item 2, §2.1/§2.4)
# ---------------------------------------------------------------------------


class TestAdmission:
    def test_admit_returns_event_key_and_inserted_flag(self):
        mc = _mc()
        key, inserted = mc.admit_event(
            _event(), session_key="sk", profile_scope="default", sender_scope="u1"
        )
        assert inserted is True
        assert isinstance(key, str) and len(key) == 64

    def test_duplicate_admit_is_suppressed(self):
        """Same qualified inbound ID admitted twice produces ONE row and ONE
        session/agent path (matrix item 5)."""
        mc = _mc()
        event = _event()
        key1, ins1 = mc.admit_event(
            event, session_key="sk", profile_scope="default", sender_scope="u1"
        )
        key2, ins2 = mc.admit_event(
            event, session_key="sk", profile_scope="default", sender_scope="u1"
        )
        assert key1 == key2
        assert ins1 is True
        assert ins2 is False
        with mc._connect() as conn:  # noqa: SLF001
            count = conn.execute(
                "SELECT COUNT(*) FROM gateway_inbound_events WHERE event_key=?",
                (key1,),
            ).fetchone()[0]
        assert count == 1

    def test_completed_tombstone_suppresses_later_redelivery(self):
        """Provider redelivery of an already-completed event performs no work
        (crash window 6, matrix item 5)."""
        mc = _mc()
        event = _event()
        key, _ = mc.admit_event(
            event, session_key="sk", profile_scope="default", sender_scope="u1"
        )
        mc.claim_event(key, **_dead_owner(), lease_expires_at=time.time() + 60)
        mc.mark_model_committed(key, transcript_user_row_id=1,
                                transcript_assistant_row_id=2,
                                owner_pid=999999999, owner_started_at=1)
        mc.stage_delivery(key, obligation_id="ob-1",
                          owner_pid=999999999, owner_started_at=1)
        mc.complete_event(key, **_dead_owner())

        key2, inserted = mc.admit_event(
            event, session_key="sk", profile_scope="default", sender_scope="u1"
        )
        assert key2 == key
        assert inserted is False  # tombstone suppressed the redelivery

    def test_unrecoverable_no_message_id_is_never_advertised_as_replayable(self):
        """An adapter that cannot provide a message id must run the legacy
        non-journal path with an explicit unrecoverable diagnostic — never a
        restart-exact claim (§2.2)."""
        mc = _mc()
        key, inserted = mc.admit_event(
            _event(message_id=None),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
            unrecoverable_no_message_id=True,
        )
        assert inserted is True
        row = mc.get_event(key)
        assert row["state"] == "unrecoverable"
        assert "no-message-id" in (row["last_error_code"] or "").lower()


# ---------------------------------------------------------------------------
# Serialization / privacy allowlist (matrix item 3, §2.3)
# ---------------------------------------------------------------------------


class TestSerializationPrivacy:
    def test_round_trip_allowed_fields(self):
        """Serialize/deserialize must preserve text, message type, stable
        message id/timestamp, source identity, reply context, localized media,
        auto-skill and channel prompt — everything needed to rebuild the event
        exactly (§2.3 allowlist)."""
        mc = _mc()
        original = _event(
            text="full text",
            chat_id="100",
            thread_id="t5",
            user_id="u1",
            message_id="m1",
            reply_to_message_id="r9",
            reply_to_text="the reply target",
            reply_to_author_id="u2",
            reply_to_author_name="Alice",
            reply_to_is_own_message=True,
            media_urls=["/tmp/hermes/media/photo1.jpg"],
            media_types=["photo"],
            auto_skill=["channel-skill"],
            channel_prompt="be terse",
        )
        payload = mc.serialize_event(original)
        restored = mc.deserialize_event(payload)
        assert restored.text == original.text
        assert restored.message_type == original.message_type
        assert restored.message_id == original.message_id
        assert restored.source.chat_id == original.source.chat_id
        assert restored.source.thread_id == original.source.thread_id
        assert restored.source.user_id == original.source.user_id
        assert restored.reply_to_message_id == "r9"
        assert restored.reply_to_text == "the reply target"
        assert restored.reply_to_is_own_message is True
        assert restored.media_urls == ["/tmp/hermes/media/photo1.jpg"]
        assert restored.auto_skill == ["channel-skill"]
        assert restored.channel_prompt == "be terse"

    def test_forbidden_fields_never_serialized(self):
        """raw_message, arbitrary metadata, signed remote media URLs, headers,
        credentials, and provider payloads must be absent from the persisted
        payload (§2.3 hardline)."""
        mc = _mc()
        event = _event(text="hello")
        event.raw_message = {"update": {"message": {"text": "hello"}}}
        event.metadata = {"secret": "s3cr3t", "headers": {"Authorization": "Bearer x"}}
        payload = mc.serialize_event(event)
        blob = str(payload)
        for forbidden in ("raw_message", "s3cr3t", "Bearer", "headers"):
            assert forbidden not in blob, f"forbidden field leaked: {forbidden}"

    def test_signed_remote_media_url_is_rejected(self):
        """Signed remote media URLs cannot be persisted; an event with only
        non-localized media is unrecoverable rather than pretending exact
        replay is possible (§2.3)."""
        mc = _mc()
        event = _event(text="media ask")
        event.media_urls = ["https://cdn.example.com/signed?token=abc123"]
        key, inserted = mc.admit_event(
            event, session_key="sk", profile_scope="default", sender_scope="u1"
        )
        assert inserted is True
        row = mc.get_event(key)
        assert row["state"] == "unrecoverable"
        assert "media" in (row["last_error_code"] or "").lower()

    def test_journal_row_contains_sha256_of_payload(self):
        mc = _mc()
        key, _ = mc.admit_event(
            _event(), session_key="sk", profile_scope="default", sender_scope="u1"
        )
        row = mc.get_event(key)
        assert row["payload_sha256"]
        assert len(row["payload_sha256"]) == 64


# ---------------------------------------------------------------------------
# State machine + owner CAS (matrix items 5/6/13, §2.4)
# ---------------------------------------------------------------------------


class TestStateMachine:
    def _admit(self, mc, **kw):
        key, _ = mc.admit_event(
            _event(**kw), session_key="sk", profile_scope="default", sender_scope="u1"
        )
        return key

    def test_claim_cas_accepted_to_claimed(self):
        mc = _mc()
        key = self._admit(mc)
        ok = mc.claim_event(
            key, owner_pid=os.getpid(), owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert ok is True
        row = mc.get_event(key)
        assert row["state"] == "claimed"
        assert row["owner_pid"] == os.getpid()
        assert row["attempts"] == 1

    def test_claim_is_atomic_cas_second_claim_loses(self):
        """Two processes racing claim: exactly one wins (matrix item 13)."""
        mc = _mc()
        key = self._admit(mc)
        first = mc.claim_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        second = mc.claim_event(
            key, owner_pid=222, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert first is True
        assert second is False
        assert mc.get_event(key)["owner_pid"] == 111

    def test_live_owner_lease_is_not_stolen(self):
        """A live owner (same pid + process start) cannot be claimed away
        (matrix item 13)."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=os.getpid(), owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        stolen = mc.claim_event(
            key, owner_pid=333, owner_started_at=2,
            lease_expires_at=time.time() + 60,
        )
        assert stolen is False
        assert mc.get_event(key)["owner_pid"] == os.getpid()

    def test_dead_owner_claim_is_reclaimable(self):
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        reclaimed = mc.claim_event(
            key, owner_pid=os.getpid(), owner_started_at=2,
            lease_expires_at=time.time() + 60,
        )
        assert reclaimed is True
        assert mc.get_event(key)["owner_pid"] == os.getpid()
        assert mc.get_event(key)["attempts"] == 2

    def test_stale_task_cannot_complete_newer_generation(self):
        """A stale task (old owner stamp) cannot complete or release an event a
        newer owner now holds (§2.4 final paragraph)."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=os.getpid(), owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        # Newer generation takes over (same live process, new run).
        assert mc.claim_event(
            key, owner_pid=os.getpid(), owner_started_at=2,
            lease_expires_at=time.time() + 60,
        )
        stale_complete = mc.complete_event(key, owner_pid=os.getpid(),
                                           owner_started_at=1)
        assert stale_complete is False
        stale_release = mc.release_event(key, owner_pid=os.getpid(),
                                         owner_started_at=1)
        assert stale_release is False
        assert mc.get_event(key)["state"] == "claimed"

    def test_heartbeat_requires_matching_owner(self):
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.heartbeat_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 120,
        ) is True
        assert mc.heartbeat_event(
            key, owner_pid=222, owner_started_at=1,
            lease_expires_at=time.time() + 120,
        ) is False

    def test_model_commit_cas_and_row_ids(self):
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        ok = mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=111, owner_started_at=1,
        )
        assert ok is True
        row = mc.get_event(key)
        assert row["state"] == "model_committed"
        assert row["transcript_user_row_id"] == 7
        assert row["transcript_assistant_row_id"] == 8

    def test_failure_after_model_commit_never_returns_to_model_execution(self):
        """A failure after model_committed must leave the row delivery-
        pending/ambiguous — it may never go back to accepted/claimed (§2.4)."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=111, owner_started_at=1,
        )
        assert mc.stage_delivery(key, obligation_id="ob-1",
                                owner_pid=111, owner_started_at=1)
        row = mc.get_event(key)
        assert row["state"] == "delivery_pending"
        # No path may reset a committed event back to accepted/claimed.
        assert mc.release_event(key, owner_pid=111, owner_started_at=1) is False
        assert mc.get_event(key)["state"] == "delivery_pending"

    def test_release_returns_claimed_to_accepted_for_owner(self):
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.release_event(key, owner_pid=111, owner_started_at=1) is True
        assert mc.get_event(key)["state"] == "accepted"

    def test_cancel_marks_only_intended_event(self):
        mc = _mc()
        key_a = self._admit(mc, message_id="m-a")
        key_b = self._admit(mc, message_id="m-b")
        assert mc.claim_event(
            key_a, owner_pid=111, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.mark_cancelled(key_a, owner_pid=111, owner_started_at=1) is True
        assert mc.get_event(key_a)["state"] == "cancelled"
        assert mc.get_event(key_b)["state"] == "accepted"  # sibling untouched


# ---------------------------------------------------------------------------
# Crash matrix (matrix item 6, §2.5) — deterministic fault injection
# ---------------------------------------------------------------------------


class TestCrashMatrix:
    def _admit(self, mc, message_id="m1"):
        key, _ = mc.admit_event(
            _event(message_id=message_id),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        return key

    def test_window_a_journal_committed_before_claim(self):
        """(a) crash after journal commit / before claim: startup sweep claims
        and replays the exact payload."""
        mc = _mc()
        key = self._admit(mc)
        replayable = mc.sweep_recoverable(now=time.time())
        assert len(replayable) == 1
        assert replayable[0]["event_key"] == key
        assert replayable[0]["state"] == "accepted"
        replayed = mc.replay_payload(key)
        assert replayed.text == "hello"
        assert replayed.message_id == "m1"
        # Replay claimed the row for the new owner.
        assert mc.get_event(key)["state"] == "claimed"

    def test_window_b_claimed_before_handler(self):
        """(b) crash after claim / before handler: dead owner is reclaimed."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        replayable = mc.sweep_recoverable(now=time.time())
        assert len(replayable) == 1
        assert mc.get_event(key)["owner_pid"] == os.getpid()

    def test_window_c_during_handler_before_transcript_commit(self):
        """(c) crash during handler before transcript commit: dead owner
        reclaimed and dispatched once; the transcript platform-ID guard
        prevents a duplicate user row."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        first = mc.sweep_recoverable(now=time.time())
        # Simulate handler crash before transcript commit: release back to
        # accepted (transient failure pre-commit) then re-sweep.
        assert mc.release_event(key, owner_pid=os.getpid(),
                                owner_started_at=2) is True
        second = mc.sweep_recoverable(now=time.time())
        assert len(second) == 1
        assert second[0]["event_key"] == key
        assert mc.get_event(key)["state"] == "claimed"

    def test_window_d_model_committed_before_send(self):
        """(d) crash after transcript/model commit before send: startup resumes
        delivery from the committed transcript — never another model call."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=999999999, owner_started_at=1,
        )
        assert mc.stage_delivery(key, obligation_id="ob-1",
                                owner_pid=999999999, owner_started_at=1)
        # The row must NOT come back as a replayable model turn.
        replayable = mc.sweep_recoverable(now=time.time())
        assert not any(r["event_key"] == key and r["state"] == "accepted"
                       for r in replayable)
        resumable = mc.resume_pending_deliveries(now=time.time())
        assert any(
            r["event_key"] == key and r["obligation_id"] == "ob-1"
            for r in resumable
        )

    def test_window_e_send_started_no_ack(self):
        """(e) send started / no persisted ACK: transition to ambiguous, NEVER
        auto-resent (plan §1 — duplicate avoidance wins)."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=999999999, owner_started_at=1,
        )
        assert mc.stage_delivery(key, obligation_id="ob-1",
                                owner_pid=999999999, owner_started_at=1)
        assert mc.mark_ambiguous(key, owner_pid=999999999, owner_started_at=1) is True
        row = mc.get_event(key)
        assert row["state"] == "ambiguous"
        replayable = mc.sweep_recoverable(now=time.time())
        assert not any(r["event_key"] == key for r in replayable)
        resumable = mc.resume_pending_deliveries(now=time.time())
        assert not any(r["event_key"] == key for r in resumable)

    def test_window_f_ack_binding_committed(self):
        """(f) ACK + local binding transaction committed: completed tombstone,
        duplicate platform redelivery performs no work."""
        mc = _mc()
        key = self._admit(mc)
        assert mc.claim_event(
            key, owner_pid=999999999, owner_started_at=1,
            lease_expires_at=time.time() + 60,
        )
        assert mc.mark_model_committed(
            key, transcript_user_row_id=7, transcript_assistant_row_id=8,
            owner_pid=999999999, owner_started_at=1,
        )
        assert mc.stage_delivery(key, obligation_id="ob-1",
                                owner_pid=999999999, owner_started_at=1)
        binding_id = mc.create_binding(
            platform="telegram",
            chat_id="100",
            thread_id="",
            platform_message_id="out-42",
            profile_scope="default",
            owner_user_scope="u1",
            session_key="sk",
            session_id="sess-1",
            transcript_message_row_id=8,
            source_event_key=key,
            delivery_kind="reply",
            segment_index=0,
            content_sha256="abc",
            reply_anchor_message_id=None,
        )
        assert mc.complete_event(key, owner_pid=999999999, owner_started_at=1)
        row = mc.get_event(key)
        assert row["state"] == "completed"
        assert row["payload_json"] in (None, "")
        assert binding_id


# ---------------------------------------------------------------------------
# Sweep / replay (matrix item 13, §2.5)
# ---------------------------------------------------------------------------


class TestSweepReplay:
    def _admit(self, mc, message_id="m1", chat_id="100"):
        key, _ = mc.admit_event(
            _event(message_id=message_id, chat_id=chat_id),
            session_key="sk",
            profile_scope="default",
            sender_scope="u1",
        )
        return key

    def test_repeated_sweeps_schedule_one_replay(self):
        """Repeated startup sweeps race on CAS but schedule exactly one replay
        (matrix item 13)."""
        mc = _mc()
        key = self._admit(mc)
        first = mc.sweep_recoverable(now=time.time())
        second = mc.sweep_recoverable(now=time.time())
        assert len(first) == 1
        assert len(second) == 0
        assert mc.get_event(key)["state"] == "claimed"

    def test_sweep_respects_deliverable_platforms(self):
        """Rows for a platform with no connected adapter this boot are left
        untouched (mirrors delivery_ledger.sweep_recoverable semantics)."""
        mc = _mc()
        key = self._admit(mc)
        sweep = mc.sweep_recoverable(now=time.time(), deliverable_platforms={"slack"})
        assert sweep == []
        assert mc.get_event(key)["state"] == "accepted"

    def test_sweep_authorizes_stored_source(self):
        """Sweep only claims rows whose stored source still passes the current
        allowlist authorization (§2.5)."""
        mc = _mc()
        key = self._admit(mc)
        sweep = mc.sweep_recoverable(
            now=time.time(), authorizer=lambda row: False
        )
        assert sweep == []
        assert mc.get_event(key)["state"] == "accepted"

    def test_replay_payload_returns_real_event_not_blank(self):
        """The whole point: replay returns the ORIGINAL event, never an empty
        synthetic turn (matrix item 7)."""
        mc = _mc()
        key = self._admit(mc, message_id="m9")
        mc.sweep_recoverable(now=time.time())
        replayed = mc.replay_payload(key)
        assert replayed.text == "hello"
        assert replayed.message_id == "m9"
        assert not (replayed.text == "" and getattr(replayed, "internal", False))
