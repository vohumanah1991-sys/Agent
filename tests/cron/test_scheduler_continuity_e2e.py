"""Scheduler-level wiring tests for the continuity seed protocol (plan §4).

Follow-up to the L3 security review (t_b07f4023): the cron/background send
path must actually invoke ``create_continuable_seed`` / ``prepare_send``
before the remote send and bind / compensate / mark-ambiguous the seed from
the send outcome — not only pass the primitive tests.

These tests drive the REAL ``cron.scheduler._deliver_result`` through the
live-adapter path with a mocked transport, using a temp HERMES_HOME so no
production state.db is touched.
"""

from __future__ import annotations

import time
from concurrent.futures import Future
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from cron.scheduler import _deliver_result


@pytest.fixture(autouse=True)
def _fresh_db(tmp_path, monkeypatch):
    home = tmp_path / ".hermes"
    home.mkdir()
    import gateway.message_continuity as mc  # noqa: PLC0415

    monkeypatch.setattr(mc, "_db_path", lambda: home / "state.db")
    yield home / "state.db"


def _mc():
    import gateway.message_continuity as mc  # noqa: PLC0415

    return mc


def _make_adapter(send_result):
    from hermes_state import SessionDB

    db = SessionDB(db_path=_mc()._db_path())
    db.create_session(session_id="sess-cron-e2e", source="gateway")
    db.close()
    adapter = AsyncMock()
    adapter.send.return_value = send_result
    adapter.create_handoff_thread = AsyncMock(return_value="9001")
    store = MagicMock()
    store.get_or_create_session = MagicMock(
        return_value=MagicMock(session_key="agent:main:telegram:thread:123:9001",
                               session_id="sess-cron-e2e")
    )
    adapter._session_store = store
    return adapter


def _deliver(job, adapter, *, thread_id=None):
    from gateway.config import Platform

    pconfig = MagicMock()
    pconfig.enabled = True
    pconfig.extra = {}
    mock_cfg = MagicMock()
    mock_cfg.platforms = {Platform.TELEGRAM: pconfig}
    mock_cfg.get_home_channel = MagicMock(return_value=None)

    loop = MagicMock()
    loop.is_running.return_value = True

    completed_future = Future()
    completed_future.set_result(adapter.send.return_value)

    def fake_run_coro(coro, _loop):
        coro.close()
        return completed_future

    standalone_send = AsyncMock(return_value={"success": True})

    with patch("gateway.config.load_gateway_config", return_value=mock_cfg), \
         patch("cron.scheduler.load_config", return_value={"cron": {"wrap_response": False}}), \
         patch("asyncio.run_coroutine_threadsafe", side_effect=fake_run_coro), \
         patch("tools.send_message_tool._send_to_platform", new=standalone_send), \
         patch("cron.scheduler._open_continuable_cron_thread", return_value="9001"), \
         patch("cron.scheduler._cron_mirror_delivery_enabled", return_value=True), \
         patch("cron.scheduler._target_matches_origin", return_value=True):
        result = _deliver_result(
            job,
            "Daily brief",
            adapters={Platform.TELEGRAM: adapter},
            loop=loop,
        )
    return result, standalone_send


class TestContinuitySeedWiring:
    def _job(self):
        return {
            "id": "j-e2e",
            "name": "Brief",
            "deliver": "origin",
            "origin": {"platform": "telegram", "chat_id": "123",
                       "user_id": "u1", "chat_name": "Ops"},
        }

    def test_ack_binds_seed_and_obligation(self):
        """Definitive ACK after the live send binds the returned message id:
        the seeded obligation goes delivered and a binding resolves the exact
        session (plan §4.4)."""
        from gateway.platforms.base import SendResult

        mc = _mc()
        adapter = _make_adapter(SendResult(success=True, message_id="out-9001"))
        result, standalone = _deliver(self._job(), adapter)

        assert standalone.await_count == 0, "live adapter must deliver"
        with mc._connect() as conn:  # noqa: SLF001
            seeds = conn.execute(
                "SELECT seed_id, state FROM gateway_continuable_seeds"
            ).fetchall()
            bindings = conn.execute(
                "SELECT platform_message_id, session_id, source_event_key "
                "FROM gateway_delivery_bindings"
            ).fetchall()
        assert len(seeds) == 1
        assert seeds[0]["state"] == "delivered"
        assert len(bindings) == 1
        assert bindings[0]["platform_message_id"] == "out-9001"
        assert bindings[0]["session_id"] == "sess-cron-e2e"

    def test_multiplex_profile_seed_resolves_only_in_origin_profile(self):
        """Secondary-profile cron delivery and reply stay in one namespace."""
        from gateway.platforms.base import SendResult

        mc = _mc()
        adapter = _make_adapter(SendResult(success=True, message_id="out-9001"))
        job = self._job()
        job["origin"]["profile"] = "research"

        _deliver(job, adapter)

        source = adapter._session_store.get_or_create_session.call_args.args[0]
        assert source.profile == "research"
        resolved = mc.resolve_binding(
            platform="telegram",
            chat_id="123",
            thread_id="9001",
            platform_message_id="out-9001",
            owner_user_scope="u1",
            profile_scope="research",
        )
        assert resolved is not None
        assert resolved["session_id"] == "sess-cron-e2e"
        assert mc.resolve_binding(
            platform="telegram",
            chat_id="123",
            thread_id="9001",
            platform_message_id="out-9001",
            owner_user_scope="u1",
            profile_scope="default",
        ) is None

    def test_definitive_failure_compensates_seed(self):
        """Definitive rejection compensates the seed: the obligation is
        failed and never surfaces for replay (plan §4.5)."""
        from gateway.platforms.base import SendResult

        mc = _mc()
        adapter = _make_adapter(SendResult(success=False, error="rejected"))
        result, standalone = _deliver(self._job(), adapter)

        with mc._connect() as conn:  # noqa: SLF001
            seeds = conn.execute(
                "SELECT seed_id, state FROM gateway_continuable_seeds"
            ).fetchall()
            obligations = conn.execute(
                "SELECT state FROM delivery_obligations"
            ).fetchall()
        assert len(seeds) == 1
        assert seeds[0]["state"] == "compensated"
        assert obligations[0]["state"] == "failed"
        # Nothing is replayable / resumable.
        assert mc.sweep_recoverable(now=time.time()) == []
        assert mc.resume_pending_deliveries(now=time.time()) == []

    def test_timeout_marks_seed_ambiguous(self):
        """Timeout / assume-delivered (in flight) marks the seed ambiguous and
        performs ZERO auto-resends (plan §4.6)."""
        mc = _mc()
        adapter = _make_adapter(None)  # never resolves
        # Force the timeout branch: run_coroutine_threadsafe returns a future
        # that blocks forever, so future.result(timeout=60) raises TimeoutError
        # and future.cancel() returns False (in flight → assume-delivered).
        from gateway.config import Platform

        pconfig = MagicMock()
        pconfig.enabled = True
        pconfig.extra = {}
        mock_cfg = MagicMock()
        mock_cfg.platforms = {Platform.TELEGRAM: pconfig}
        mock_cfg.get_home_channel = MagicMock(return_value=None)
        loop = MagicMock()
        loop.is_running.return_value = True

        blocking = Future()

        def fake_run_coro(coro, _loop):
            coro.close()
            return blocking

        def fake_cancel():
            return False  # already running on the wire

        blocking.cancel = fake_cancel
        standalone_send = AsyncMock(return_value={"success": True})

        with patch("gateway.config.load_gateway_config", return_value=mock_cfg), \
             patch("cron.scheduler.load_config", return_value={"cron": {"wrap_response": False}}), \
             patch("asyncio.run_coroutine_threadsafe", side_effect=fake_run_coro), \
             patch("tools.send_message_tool._send_to_platform", new=standalone_send), \
             patch("cron.scheduler._open_continuable_cron_thread", return_value="9001"), \
             patch("cron.scheduler._cron_mirror_delivery_enabled", return_value=True), \
             patch("cron.scheduler._target_matches_origin", return_value=True):
            _deliver_result(
                self._job(),
                "Daily brief",
                adapters={Platform.TELEGRAM: adapter},
                loop=loop,
            )

        with mc._connect() as conn:  # noqa: SLF001
            seeds = conn.execute(
                "SELECT seed_id, state FROM gateway_continuable_seeds"
            ).fetchall()
        assert len(seeds) == 1
        assert seeds[0]["state"] == "ambiguous"
