"""The background review fork must account its token usage on the parent session.

The fork pins the parent's ``session_id`` (for prefix-cache parity) but used to be
constructed without a ``session_db``. ``conversation_loop.py`` guards its
``update_token_counts`` write on ``if agent._session_db and agent.session_id``, so
every token the review burned was billed by the provider, logged to the observability
backend under the parent's session id, and recorded nowhere in ``state.db`` — leaving
the session row short by the whole review (measured: the trailing 4-9 API calls of a
pass, 10-27% of its cost depending on model).

Passing the parent's session_db fixes the accounting. It must NOT also make the fork
write its own turns into the parent's message log — the review is a fork of the
conversation, not a continuation of it.
"""

from unittest.mock import MagicMock, patch


def _make_agent_stub(agent_cls, session_db=None):
    """Minimal AIAgent-like object with just enough state for _spawn_background_review."""
    agent = object.__new__(agent_cls)
    agent.model = "test-model"
    agent.platform = "test"
    agent.provider = "openai"
    agent.session_id = "sess-123"
    agent.quiet_mode = True
    agent._memory_store = None
    agent._memory_enabled = True
    agent._user_profile_enabled = False
    agent._memory_nudge_interval = 5
    agent._skill_nudge_interval = 5
    agent.background_review_callback = None
    agent.status_callback = None
    agent._cached_system_prompt = None
    agent._session_db = session_db
    import datetime as _dt
    agent.session_start = _dt.datetime(2026, 1, 1, 12, 0, 0)
    agent._MEMORY_REVIEW_PROMPT = "review memory"
    agent._SKILL_REVIEW_PROMPT = "review skills"
    agent._COMBINED_REVIEW_PROMPT = "review both"
    agent.enabled_toolsets = ["memory", "skills"]
    agent.disabled_toolsets = []
    return agent


class _SyncThread:
    """Drop-in replacement for threading.Thread that runs the target inline."""

    def __init__(self, *, target=None, daemon=None, name=None):
        self._target = target

    def start(self):
        if self._target:
            self._target()


def _capture_fork_kwargs(agent):
    captured = {}

    def _capture_init(self, *args, **kwargs):
        captured.update(kwargs)
        raise RuntimeError("stop after capturing init args")

    import run_agent

    with patch.object(run_agent.AIAgent, "__init__", _capture_init), \
         patch("threading.Thread", _SyncThread):
        agent._spawn_background_review(
            messages_snapshot=[],
            review_memory=True,
            review_skills=True,
        )
    return captured


def test_review_fork_inherits_parent_session_db():
    """Without this the fork's tokens never reach state.db (silent cost under-count)."""
    import run_agent

    sentinel = object()
    agent = _make_agent_stub(run_agent.AIAgent, session_db=sentinel)

    captured = _capture_fork_kwargs(agent)

    assert "session_db" in captured, "AIAgent.__init__ was not called with session_db"
    assert captured["session_db"] is sentinel, (
        "review fork must receive the PARENT's session_db so its per-call "
        "update_token_counts deltas land on the parent's (pinned) session row"
    )
    # The fork pins the parent's session_id, so its token deltas must attribute there.
    assert captured.get("parent_session_id") == agent.session_id


def test_review_fork_tolerates_a_parent_without_a_session_db():
    """CLI/embedded callers may run with no session store at all."""
    import run_agent

    agent = _make_agent_stub(run_agent.AIAgent, session_db=None)
    delattr(agent, "_session_db")

    captured = _capture_fork_kwargs(agent)

    assert captured.get("session_db", "UNSET") is None


def test_skip_flag_keeps_the_fork_out_of_the_parent_message_log():
    """Sharing a session_db is for token accounting only — not for transcript writes."""
    import run_agent

    db = MagicMock()
    agent = object.__new__(run_agent.AIAgent)
    agent._session_db = db
    agent._session_db_created = True
    agent.session_id = "sess-123"
    agent._skip_session_db_message_flush = True

    agent._flush_messages_to_session_db([{"role": "user", "content": "hi"}])

    db.append_message.assert_not_called()
    db.create_session.assert_not_called()
