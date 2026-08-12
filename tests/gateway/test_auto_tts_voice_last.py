"""Auto-TTS voice replies must land AFTER the text reply (voice-last).

Regression tests for the 2026-08-11 change: the base-adapter auto-TTS block
moved from before the text send to after it, and GatewayRunner defers
non-streaming auto voice replies via the ``auto_tts_wanted`` event marker so
the base post-handler delivers them voice-last.
"""

import asyncio
import json
from pathlib import Path
from unittest.mock import AsyncMock, patch

import pytest

from gateway.config import Platform, PlatformConfig
from gateway.platforms.base import (
    BasePlatformAdapter,
    MessageEvent,
    MessageType,
    SendResult,
)
from gateway.session import SessionSource, build_session_key


class _OrderAdapter(BasePlatformAdapter):
    def __init__(self, platform: Platform = Platform.TELEGRAM):
        super().__init__(PlatformConfig(enabled=True, token="fake-token"), platform)
        self.order = []  # "text" / "voice" in delivery order

    async def connect(self, *, is_reconnect: bool = False) -> bool:
        return True

    async def disconnect(self) -> None:
        return None

    async def send(self, chat_id, content, reply_to=None, metadata=None) -> SendResult:
        self.order.append("text")
        return SendResult(success=True, message_id="1")

    async def send_typing(self, chat_id: str, metadata=None) -> None:
        return None

    async def stop_typing(self, chat_id: str, metadata=None) -> None:
        return None

    async def get_chat_info(self, chat_id: str):
        return {"id": chat_id}


def _hold_typing():
    async def hold(*_args, **_kwargs):
        await asyncio.Event().wait()

    return hold


def _make_event(
    message_type: MessageType = MessageType.VOICE,
    metadata: dict | None = None,
) -> MessageEvent:
    return MessageEvent(
        text="hello",
        message_type=message_type,
        source=SessionSource(
            platform=Platform.TELEGRAM,
            chat_id="-1001",
            chat_type="group",
        ),
        message_id="voice-1",
        metadata=metadata or {},
    )


async def _run(adapter: _OrderAdapter, event: MessageEvent, tts_success: bool = True):
    adapter._keep_typing = _hold_typing()
    adapter._should_auto_tts_for_chat = lambda _chat_id: True

    async def record_voice(*_args, **_kwargs):
        adapter.order.append("voice")
        return SendResult(success=True, message_id="tts-1")

    adapter.play_tts = AsyncMock(side_effect=record_voice)
    adapter.set_message_handler(lambda _event: asyncio.sleep(0, result="reply text"))

    def fake_tts(*, text, output_path=None):
        Path(output_path).parent.mkdir(parents=True, exist_ok=True)
        if tts_success:
            Path(output_path).write_bytes(b"fake audio")
            return json.dumps({"success": True, "file_path": output_path})
        return json.dumps({"success": False, "error": "backend exploded"})

    with patch("tools.tts_tool.check_tts_requirements", return_value=True), patch(
        "tools.tts_tool.text_to_speech_tool", side_effect=fake_tts
    ):
        await adapter._process_message_background(
            event, build_session_key(event.source)
        )
    return adapter


@pytest.mark.asyncio
async def test_voice_input_auto_tts_delivers_voice_after_text():
    """Voice input with auto-TTS on: text first, voice note last."""
    adapter = await _run(_OrderAdapter(), _make_event())
    assert adapter.order == ["text", "voice"]


@pytest.mark.asyncio
async def test_runner_marker_fires_voice_last_for_text_input():
    """Runner-deferred auto voice reply (auto_tts_wanted) also lands last."""
    adapter = await _run(
        _OrderAdapter(),
        _make_event(
            message_type=MessageType.TEXT,
            metadata={"auto_tts_wanted": True},
        ),
    )
    assert adapter.order == ["text", "voice"]


@pytest.mark.asyncio
async def test_text_input_without_marker_gets_no_voice():
    """Plain text input must not trigger auto-TTS without the marker."""
    adapter = await _run(_OrderAdapter(), _make_event(message_type=MessageType.TEXT))
    adapter.play_tts.assert_not_awaited()
    assert adapter.order == ["text"]


@pytest.mark.asyncio
async def test_tts_failure_still_delivers_text():
    """A failing TTS backend must never suppress the text reply."""
    adapter = await _run(_OrderAdapter(), _make_event(), tts_success=False)
    adapter.play_tts.assert_not_awaited()
    assert adapter.order == ["text"]
