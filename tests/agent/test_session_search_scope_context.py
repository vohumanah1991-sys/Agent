from types import SimpleNamespace

from agent.tool_executor import _session_search_scope_context


def test_session_search_scope_context_uses_native_private_gateway_fields():
    agent = SimpleNamespace(
        session_id="session-1",
        platform="telegram",
        _chat_id="chat-1",
        _thread_id="topic-7",
        chat_id="wrong-public-field",
        thread_id="wrong-public-field",
    )

    assert _session_search_scope_context(agent) == {
        "current_session_id": "session-1",
        "current_platform": "telegram",
        "current_chat_id": "chat-1",
        "current_thread_id": "topic-7",
    }
