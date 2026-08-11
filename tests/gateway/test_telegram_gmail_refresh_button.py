"""Tests for the deterministic Gmail refresh callback."""
from types import SimpleNamespace

import pytest

from plugins.platforms.telegram import adapter as telegram_adapter


@pytest.mark.asyncio
async def test_refresh_callback_queues_read_only_helper_and_keeps_button(monkeypatch, tmp_path):
    script = tmp_path / ".hermes" / "scripts" / "gmail-triage" / "refresh-all.sh"
    script.parent.mkdir(parents=True)
    script.write_text("#!/bin/bash\nexit 0\n")

    monkeypatch.setattr(telegram_adapter._Path, "home", classmethod(lambda cls: tmp_path))
    launched = []

    class Process:
        returncode = 0

        async def communicate(self):
            return b"", b""

    async def fake_exec(*cmd, **_kwargs):
        launched.append(cmd)
        return Process()

    monkeypatch.setattr(telegram_adapter.asyncio, "create_subprocess_exec", fake_exec)

    answers = []
    edits = []

    class Query:
        from_user = SimpleNamespace(id=8043034658, first_name="Isaac")
        message = SimpleNamespace(text="Email Briefing")

        async def answer(self, *, text):
            answers.append(text)

        async def edit_message_text(self, **kwargs):
            edits.append(kwargs)

    instance = object.__new__(telegram_adapter.TelegramAdapter)
    instance.platform = telegram_adapter.Platform.TELEGRAM
    instance._is_callback_user_authorized = lambda *_args, **_kwargs: True

    await instance._handle_gmail_triage_callback(
        Query(),
        "gt:refresh:all",
        query_chat_id=-1004343464011,
        query_chat_type="supergroup",
        query_thread_id=None,
        query_user_name="Isaac",
    )

    assert launched == [(str(script), "all")]
    assert answers == ["↻ refresh started"]
    assert edits == []
