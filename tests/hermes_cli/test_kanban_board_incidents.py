from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb


@pytest.fixture
def conn(tmp_path: Path):
    db = kb.connect(tmp_path / "kanban.db")
    try:
        yield db
    finally:
        db.close()


def test_incident_dedup_ack_resolve_and_reopen(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents

    first = incidents.upsert_incident(
        conn,
        condition="review_gate",
        stable_key="task:t_1:review",
        summary="Review approval required",
        task_id="t_1",
        evidence={"reason": "review-required"},
        now=100,
    )
    same = incidents.upsert_incident(
        conn,
        condition="review_gate",
        stable_key="task:t_1:review",
        summary="Review approval required",
        task_id="t_1",
        evidence={"reason": "review-required"},
        now=110,
    )
    assert same.incident_id == first.incident_id
    assert same.occurrences == 2
    assert len(incidents.list_pending_delivery(conn)) == 1

    assert incidents.claim_delivery(conn, first.incident_id, now=110)
    assert incidents.mark_delivered(conn, first.incident_id, now=111)
    assert incidents.list_pending_delivery(conn) == []
    assert incidents.acknowledge_incident(conn, first.incident_id, actor="isaac", now=112)
    acknowledged = incidents.get_incident(conn, first.incident_id)
    assert acknowledged.state == "acknowledged"

    incidents.reconcile_incidents(conn, active_fingerprints=set(), now=120)
    assert incidents.get_incident(conn, first.incident_id).state == "resolved"

    reopened = incidents.upsert_incident(
        conn,
        condition="review_gate",
        stable_key="task:t_1:review",
        summary="Review approval required again",
        task_id="t_1",
        evidence={"reason": "review-required"},
        now=130,
    )
    assert reopened.incident_id != first.incident_id
    assert reopened.generation == 2
    assert len(incidents.list_pending_delivery(conn)) == 1


def test_delivered_incident_reopens_for_material_change(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents

    first = incidents.upsert_incident(
        conn,
        condition="input_gate",
        stable_key="board-input",
        material_key="task-a",
        summary="one blocked task",
        task_id="task-a",
        run_id=1,
        evidence={"task_ids": ["task-a"]},
        now=100,
    )
    assert incidents.claim_delivery(conn, first.incident_id, now=101)
    assert incidents.mark_delivered(conn, first.incident_id, now=102)

    unchanged = incidents.upsert_incident(
        conn,
        condition="input_gate",
        stable_key="board-input",
        material_key="task-a",
        summary="one blocked task",
        task_id="task-a",
        run_id=1,
        evidence={"task_ids": ["task-a"]},
        now=103,
    )
    assert unchanged.incident_id == first.incident_id
    assert incidents.list_pending_delivery(conn) == []

    changed = incidents.upsert_incident(
        conn,
        condition="input_gate",
        stable_key="board-input",
        material_key="task-a,task-b",
        summary="two blocked tasks",
        task_id=None,
        run_id=None,
        evidence={"task_ids": ["task-a", "task-b"]},
        now=104,
    )
    assert changed.generation == 2
    assert [item.incident_id for item in incidents.list_pending_delivery(conn)] == [
        changed.incident_id
    ]


def test_acknowledged_snapshot_cannot_be_claimed_for_delivery(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents

    incident = incidents.upsert_incident(
        conn,
        condition="input_gate",
        stable_key="dev-team:input_gate",
        summary="needs approval",
        now=200,
    )
    assert incidents.list_pending_delivery(conn)
    assert incidents.acknowledge_incident(
        conn, incident.incident_id, actor="isaac", now=201
    )
    assert not incidents.claim_delivery(conn, incident.incident_id, now=202)


def test_stale_delivery_claim_returns_to_pending(conn, monkeypatch) -> None:
    from hermes_cli import kanban_board_incidents as incidents

    incident = incidents.upsert_incident(
        conn,
        condition="security_gate",
        stable_key="dev-team:security_gate",
        summary="security approval",
        now=300,
    )
    assert incidents.claim_delivery(conn, incident.incident_id, now=300)
    monkeypatch.setattr(incidents.time, "time", lambda: 601)
    pending = incidents.list_pending_delivery(conn)
    assert [row.incident_id for row in pending] == [incident.incident_id]


def test_scanner_only_escalates_unresolvable_conditions(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents
    from hermes_cli.kanban_supervisor import resolve_adaptive_supervisor_config

    human = kb.create_task(conn, title="Approve release", assignee="devintegrator")
    claimed = kb.claim_task(conn, human, claimer="devintegrator:test")
    assert claimed
    assert kb.block_task(
        conn,
        human,
        reason="review-required: external reviewer approval",
        kind="needs_input",
        expected_run_id=claimed.current_run_id,
    )

    dependency_parent = kb.create_task(conn, title="Parent", assignee="devbuilder")
    dependency_child = kb.create_task(
        conn,
        title="Child",
        assignee="devbuilder",
        parents=[dependency_parent],
    )

    recoverable = kb.create_task(conn, title="Recover me", assignee="devbuilder")
    claimed = kb.claim_task(conn, recoverable, claimer="devbuilder:test")
    assert claimed
    assert kb.block_task(
        conn,
        recoverable,
        reason="retryable source defect",
        kind="recoverable",
        fingerprint="same-failure",
        expected_run_id=claimed.current_run_id,
    )

    cfg = resolve_adaptive_supervisor_config({
        "kanban": {"adaptive_supervisor": {
            "enabled": True,
            "assignee": "cautious",
            "boards": ["dev-team"],
            "max_recovery_cycles": 2,
        }}
    })
    active = incidents.scan_board_incidents(
        conn,
        board="dev-team",
        adaptive_config=cfg,
        failure_limit=2,
        now=200,
    )
    pending = incidents.list_pending_delivery(conn)
    assert len(pending) == 1
    assert pending[0].condition == "review_deadlock"
    assert pending[0].task_id == human
    assert dependency_child not in {item.task_id for item in pending}
    assert recoverable not in {item.task_id for item in pending}
    assert active == {pending[0].fingerprint}


def test_acknowledged_condition_reopens_only_for_materially_changed_task_set(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents
    from hermes_cli.kanban_supervisor import resolve_adaptive_supervisor_config

    cfg = resolve_adaptive_supervisor_config({"kanban": {"adaptive_supervisor": {}}})

    def _blocked(title: str) -> str:
        task_id = kb.create_task(conn, title=title, assignee="devbuilder")
        run = kb.claim_task(conn, task_id, claimer="devbuilder:test")
        assert run
        assert kb.block_task(
            conn,
            task_id,
            reason="operator input required",
            kind="needs_input",
            expected_run_id=run.current_run_id,
        )
        return task_id

    first_task = _blocked("First approval")
    incidents.scan_board_incidents(
        conn, board="dev-team", adaptive_config=cfg, failure_limit=2, now=500
    )
    first = incidents.list_pending_delivery(conn)[0]
    assert incidents.acknowledge_incident(conn, first.incident_id, actor="isaac", now=501)

    # The unchanged task set stays acknowledged and quiet.
    incidents.scan_board_incidents(
        conn, board="dev-team", adaptive_config=cfg, failure_limit=2, now=502
    )
    assert incidents.list_pending_delivery(conn) == []

    second_task = _blocked("Second approval")
    incidents.scan_board_incidents(
        conn, board="dev-team", adaptive_config=cfg, failure_limit=2, now=503
    )
    reopened = incidents.list_pending_delivery(conn)
    assert len(reopened) == 1
    assert reopened[0].generation == 2
    assert set(reopened[0].evidence["task_ids"]) == {first_task, second_task}


def test_running_task_does_not_raise_completion_judge_loop_incident(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents
    from hermes_cli.kanban_supervisor import resolve_adaptive_supervisor_config

    task_id = kb.create_task(conn, title="Still evaluating", assignee="devbuilder")
    run = kb.claim_task(conn, task_id, claimer="devbuilder:test")
    assert run
    for _ in range(2):
        conn.execute(
            "INSERT INTO task_events(task_id, run_id, kind, payload, created_at) "
            "VALUES (?, ?, 'completion_judge_rejected', ?, ?)",
            (
                task_id,
                run.current_run_id,
                json.dumps({"fingerprint": "judge:same"}),
                550,
            ),
        )
    conn.commit()
    cfg = resolve_adaptive_supervisor_config({"kanban": {"adaptive_supervisor": {}}})
    incidents.scan_board_incidents(
        conn, board="dev-team", adaptive_config=cfg, failure_limit=2, now=551
    )
    assert incidents.list_pending_delivery(conn) == []


def test_recovery_exhaustion_crash_and_judge_loop_are_deduplicated(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents
    from hermes_cli.kanban_supervisor import resolve_adaptive_supervisor_config

    task_id = kb.create_task(conn, title="Repeated defect", assignee="devbuilder")
    claimed = kb.claim_task(conn, task_id, claimer="devbuilder:test")
    assert claimed
    assert kb.block_task(
        conn,
        task_id,
        reason="same source failure",
        kind="recoverable",
        fingerprint="source:same",
        expected_run_id=claimed.current_run_id,
    )
    for index in range(2):
        kb.create_task(
            conn,
            title=f"prior recovery {index}",
            assignee="cautious",
            idempotency_key=f"adaptive-supervisor:dev-team:{task_id}:prior-{index}",
            created_by="adaptive-supervisor",
        )
    conn.execute("UPDATE tasks SET consecutive_failures = 2 WHERE id = ?", (task_id,))
    for _ in range(2):
        conn.execute(
            "INSERT INTO task_events(task_id, kind, payload, created_at) VALUES (?, 'completion_judge_rejected', ?, ?)",
            (task_id, json.dumps({"fingerprint": "judge:same", "reason": "same rejection"}), 250),
        )
    conn.commit()

    cfg = resolve_adaptive_supervisor_config({
        "kanban": {"adaptive_supervisor": {
            "enabled": True,
            "assignee": "cautious",
            "boards": ["dev-team"],
            "max_recovery_cycles": 2,
        }}
    })
    incidents.scan_board_incidents(conn, board="dev-team", adaptive_config=cfg, failure_limit=2, now=300)
    conditions = {item.condition for item in incidents.list_pending_delivery(conn)}
    assert conditions == {"recovery_exhausted", "repeated_crash", "completion_judge_loop"}


def test_acknowledgement_does_not_mutate_task_or_bypass_gate(conn) -> None:
    from hermes_cli import kanban_board_incidents as incidents

    task_id = kb.create_task(conn, title="Security approval", assignee="devsecurity")
    claimed = kb.claim_task(conn, task_id, claimer="devsecurity:test")
    assert claimed
    assert kb.block_task(
        conn,
        task_id,
        reason="security review required",
        kind="needs_input",
        expected_run_id=claimed.current_run_id,
    )
    incident = incidents.upsert_incident(
        conn,
        condition="security_gate",
        stable_key=f"task:{task_id}:security",
        summary="Security review required",
        task_id=task_id,
        evidence={},
        now=400,
    )
    assert incidents.acknowledge_incident(conn, incident.incident_id, actor="isaac", now=401)
    task = kb.get_task(conn, task_id)
    assert task.status == "blocked"
    assert task.block_kind == "needs_input"
