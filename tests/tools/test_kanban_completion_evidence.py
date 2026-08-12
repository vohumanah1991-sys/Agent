from __future__ import annotations

import json
from pathlib import Path
from types import SimpleNamespace

import pytest

from hermes_cli import kanban_db as kb
from tools import kanban_tools as kt


def test_completion_judge_receives_structured_scoped_evidence(monkeypatch: pytest.MonkeyPatch) -> None:
    task = SimpleNamespace(
        id="t_scope",
        title="TDD: write failing-first contracts",
        body="ROLE CONTRACT: tests only; product implementation belongs to child cards.",
        goal_mode=True,
    )
    captured = {}
    monkeypatch.setattr(kt, "_goal_judge_available", lambda: True)

    def fake_judge_goal(*, goal, last_response, **kwargs):
        captured["goal"] = goal
        captured["last_response"] = json.loads(last_response)
        return "done", "", False, None, False

    monkeypatch.setattr(kt, "judge_goal", fake_judge_goal)
    rejection = kt._goal_mode_handoff_rejection(
        task,
        summary="24 failing-first tests committed and expected-red on baseline.",
        metadata={"tests": "24 expected failures", "commit": "abc123"},
        created_cards=["t_builder"],
    )
    assert rejection is None
    assert captured["last_response"]["summary"].startswith("24 failing-first")
    assert captured["last_response"]["verification"]["tests"] == "24 expected failures"
    assert captured["last_response"]["continuation_cards"] == ["t_builder"]
    assert "Evaluate only this card's scoped role" in captured["goal"]


def test_legacy_review_required_block_parks_for_explicit_reviewer(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "kanban.db"
    conn = kb.connect(db_path)
    task_id = kb.create_task(
        conn,
        title="Implementation ready for review",
        body="Review is mandatory",
        assignee="devbuilder",
        goal_mode=False,
    )
    claimed = kb.claim_task(conn, task_id, claimer="devbuilder:test")
    assert claimed
    conn.close()

    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(claimed.current_run_id))

    result = json.loads(
        kt._handle_block(
            {
                "reason": "review-required: implementation and focused tests complete",
                "kind": "needs_input",
            }
        )
    )
    assert result["status"] == "blocked"
    assert result["legacy_review_requires_explicit_reviewer"] is True
    conn = kb.connect(db_path)
    task = kb.get_task(conn, task_id)
    assert task is not None
    assert task.status == "blocked"
    assert task.block_kind == "needs_input"
    events = kb.list_events(conn, task_id)
    assert any(event.kind == "blocked" for event in events)
    assert not any(event.kind == "review_requested" for event in events)
    conn.close()


def test_completion_judge_recurrence_is_scoped_to_current_run(tmp_path: Path) -> None:
    conn = kb.connect(tmp_path / "kanban.db")
    task_id = kb.create_task(conn, title="Retryable judged task", assignee="devbuilder")
    first = kb.claim_task(conn, task_id, claimer="devbuilder:first")
    assert first is not None
    assert kb.record_completion_judge_rejection(
        conn,
        task_id,
        reason="same rejection",
        fingerprint="same-fingerprint",
        expected_run_id=first.current_run_id,
    ) == 1
    assert kb.block_task(
        conn,
        task_id,
        reason="retry",
        kind="recoverable",
        expected_run_id=first.current_run_id,
    )
    assert kb.unblock_task(conn, task_id)
    second = kb.claim_task(conn, task_id, claimer="devbuilder:second")
    assert second is not None
    assert second.current_run_id != first.current_run_id
    assert kb.record_completion_judge_rejection(
        conn,
        task_id,
        reason="same rejection",
        fingerprint="same-fingerprint",
        expected_run_id=second.current_run_id,
    ) == 1
    conn.close()


def test_repeated_identical_judge_rejection_blocks_for_human_without_completion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    db_path = tmp_path / "kanban.db"
    conn = kb.connect(db_path)
    task_id = kb.create_task(
        conn,
        title="TDD scoped handoff",
        body="Tests-only role",
        assignee="devtdd",
        goal_mode=True,
    )
    claimed = kb.claim_task(conn, task_id, claimer="devtdd:test")
    assert claimed
    conn.close()

    monkeypatch.setenv("HERMES_KANBAN_DB", str(db_path))
    monkeypatch.setenv("HERMES_KANBAN_TASK", task_id)
    monkeypatch.setenv("HERMES_KANBAN_RUN_ID", str(claimed.current_run_id))
    monkeypatch.setattr(kt, "_goal_judge_available", lambda: True)
    monkeypatch.setattr(
        kt,
        "judge_goal",
        lambda **kwargs: ("continue", "missing verification evidence", False, None, False),
    )

    first = json.loads(kt._handle_complete({"summary": "same evidence"}))
    assert "error" in first
    conn = kb.connect(db_path)
    assert kb.get_task(conn, task_id).status == "running"
    conn.close()

    second = json.loads(kt._handle_complete({"summary": "same evidence"}))
    assert "error" in second
    assert "human review" in second["error"].lower()
    conn = kb.connect(db_path)
    task = kb.get_task(conn, task_id)
    assert task.status == "blocked"
    assert task.block_kind == "needs_input"
    events = kb.list_events(conn, task_id)
    rejected = [event for event in events if event.kind == "completion_judge_rejected"]
    assert len(rejected) == 2
    assert rejected[0].payload["fingerprint"] == rejected[1].payload["fingerprint"]
    assert not any(event.kind == "completed" for event in events)
    conn.close()
