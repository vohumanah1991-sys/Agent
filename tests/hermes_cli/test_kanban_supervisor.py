from __future__ import annotations

import json
from pathlib import Path

import pytest

from hermes_cli import kanban_db as kb
from hermes_cli.kanban_supervisor import (
    create_recovery_cards,
    resolve_adaptive_supervisor_config,
)


@pytest.fixture
def conn(tmp_path: Path, monkeypatch: pytest.MonkeyPatch):
    from hermes_cli import profiles

    # The unit environment's profile root does not contain the roster profiles;
    # emulate the real machine for the supervisor assignee only.
    monkeypatch.setattr(
        profiles, "profile_exists", lambda name: name == "devintegrator"
    )
    db = kb.connect(tmp_path / "kanban.db")
    try:
        yield db
    finally:
        db.close()


def _config(**overrides):
    raw = {
        "enabled": True,
        "assignee": "devintegrator",
        "boards": ["dev-team"],
        "skills": ["tristar/dev-team"],
        "eligible_block_kinds": ["recoverable", "transient"],
        "max_per_tick": 3,
        "max_runtime_seconds": 900,
        "max_block_age_seconds": 3600,
        "max_recovery_cycles": 2,
    }
    raw.update(overrides)
    return resolve_adaptive_supervisor_config(
        {"kanban": {"adaptive_supervisor": raw}}
    )


def _blocked(conn, *, kind="recoverable", title="Implement feature"):
    task_id = kb.create_task(conn, title=title, assignee="devbuilder")
    claimed = kb.claim_task(conn, task_id, claimer="devbuilder:test")
    assert claimed is not None
    assert kb.block_task(
        conn,
        task_id,
        reason="Focused tests still fail in the provider boundary.",
        kind=kind,
        fingerprint="pytest:provider-boundary:assertion",
        expected_run_id=claimed.current_run_id,
    )
    return task_id


def test_config_is_fail_closed_and_board_scoped():
    disabled = resolve_adaptive_supervisor_config({})
    assert disabled.enabled is False
    assert disabled.assignee is None

    malformed = resolve_adaptive_supervisor_config(
        {"kanban": {"adaptive_supervisor": {"enabled": True}}}
    )
    assert malformed.enabled is True
    assert malformed.applies_to("dev-team") is False

    no_board = _config(boards=[])
    assert no_board.applies_to("dev-team") is False

    configured = _config(
        max_per_tick="bad",
        max_runtime_seconds=1,
        max_block_age_seconds=1,
    )
    assert configured.applies_to("dev-team") is True
    assert configured.applies_to("other") is False
    assert configured.max_per_tick == 3
    assert configured.max_runtime_seconds == 60
    assert configured.max_block_age_seconds == 60

    unsafe = _config(eligible_block_kinds=["needs_input", "dependency"])
    assert unsafe.eligible_block_kinds == frozenset()


def test_eligible_block_creates_one_idempotent_supervisor_card(conn):
    blocked_id = _blocked(conn, kind="recoverable")

    first = create_recovery_cards(conn, board="dev-team", config=_config())
    second = create_recovery_cards(conn, board="dev-team", config=_config())

    assert len(first) == 1
    assert second == []
    supervisor = kb.get_task(conn, first[0])
    assert supervisor is not None
    assert supervisor.status == "ready"
    assert supervisor.assignee == "devintegrator"
    assert supervisor.created_by == "adaptive-supervisor"
    assert supervisor.priority == 100
    assert supervisor.max_runtime_seconds == 900
    assert supervisor.skills == ["tristar/dev-team"]
    assert supervisor.idempotency_key is not None
    assert supervisor.idempotency_key.startswith(
        f"adaptive-supervisor:dev-team:{blocked_id}:"
    )
    assert "control-plane work only" in (supervisor.body or "")
    marker = (supervisor.body or "").split("BLOCKED_EVENT_JSON:\n", 1)[1]
    evidence = json.loads(marker)
    assert evidence["blocked_task_id"] == blocked_id
    assert evidence["block_kind"] == "recoverable"
    assert evidence["fingerprint"] == "pytest:provider-boundary:assertion"
    assert "provider boundary" in evidence["reason"]


def test_supervisor_copy_redacts_direct_db_secret_evidence(conn):
    task_id = kb.create_task(conn, title="Secret-bearing block", assignee="devbuilder")
    claimed = kb.claim_task(conn, task_id, claimer="devbuilder:test")
    assert claimed is not None
    marker = "ghp_" + "A" * 40
    assert kb.block_task(
        conn,
        task_id,
        reason=f"provider rejected {marker}",
        kind="recoverable",
        fingerprint=f"provider:{marker}",
        expected_run_id=claimed.current_run_id,
    )

    created = create_recovery_cards(conn, board="dev-team", config=_config())
    assert len(created) == 1
    body = kb.get_task(conn, created[0]).body or ""
    assert marker not in body
    assert "provider rejected" in body


def test_missing_assignee_does_not_consume_recovery_event(conn):
    _blocked(conn, kind="recoverable", title="No spawnable supervisor")
    config = _config(assignee="missing-supervisor-zz9")

    assert create_recovery_cards(conn, board="dev-team", config=config) == []
    # Second tick still sees the block as eligible: no key was consumed.
    assert create_recovery_cards(conn, board="dev-team", config=config) == []
    count = conn.execute(
        "SELECT COUNT(*) FROM tasks WHERE created_by = 'adaptive-supervisor'"
    ).fetchone()[0]
    assert count == 0


def test_forged_idempotency_keys_cannot_exhaust_recovery_budget(conn):
    blocked_id = _blocked(conn, kind="recoverable", title="Budget protected")
    # A worker forges ordinary cards under the supervisor's predictable prefix.
    for index in range(5):
        kb.create_task(
            conn,
            title=f"forged card {index}",
            assignee="devbuilder",
            idempotency_key=f"adaptive-supervisor:dev-team:{blocked_id}:forged-{index}",
            created_by="devbuilder",
        )

    created = create_recovery_cards(conn, board="dev-team", config=_config())
    assert len(created) == 1
    supervisor = kb.get_task(conn, created[0])
    assert supervisor is not None
    assert supervisor.created_by == "adaptive-supervisor"


def test_forged_exact_key_is_never_adopted(conn):
    blocked_id = _blocked(conn, kind="recoverable", title="Poisoned key")
    run = kb.latest_run(conn, blocked_id)
    assert run is not None
    forged_key = f"adaptive-supervisor:dev-team:{blocked_id}:{run.id}"
    kb.create_task(
        conn,
        title="attacker exact key",
        assignee="devbuilder",
        idempotency_key=forged_key,
        created_by="devbuilder",
    )

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []
    cards = conn.execute(
        "SELECT id FROM tasks WHERE idempotency_key = ?",
        (forged_key,),
    ).fetchall()
    assert len(cards) == 1
    forged_card = kb.get_task(conn, cards[0]["id"])
    assert forged_card is not None
    assert forged_card.created_by == "devbuilder"


def test_archived_same_run_card_is_not_recreated(conn):
    blocked_id = _blocked(conn, kind="recoverable", title="Archived recovery")
    created = create_recovery_cards(conn, board="dev-team", config=_config())
    assert len(created) == 1
    conn.execute("UPDATE tasks SET status = 'archived' WHERE id = ?", (created[0],))
    conn.commit()

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []
    count = conn.execute(
        "SELECT COUNT(*) FROM tasks WHERE idempotency_key LIKE ?",
        (f"adaptive-supervisor:dev-team:{blocked_id}:%",),
    ).fetchone()[0]
    assert count == 1


def test_task_level_cycle_budget_is_independent_of_fingerprint(conn):
    blocked_id = _blocked(conn, kind="recoverable", title="Bounded recovery")
    for index in range(2):
        kb.create_task(
            conn,
            title=f"prior recovery {index}",
            assignee="devintegrator",
            idempotency_key=f"adaptive-supervisor:dev-team:{blocked_id}:prior-{index}",
            created_by="adaptive-supervisor",
        )

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []


def test_human_and_dependency_blocks_do_not_spawn_supervisor(conn):
    _blocked(conn, kind="needs_input", title="Needs operator approval")
    _blocked(conn, kind="capability", title="Missing credential/access")
    dependency = kb.create_task(conn, title="Wait for parent", assignee="devbuilder")
    claimed = kb.claim_task(conn, dependency, claimer="devbuilder:test")
    assert claimed is not None
    parent = kb.create_task(conn, title="Upstream parent", assignee="devbuilder")
    kb.link_tasks(conn, parent_id=parent, child_id=dependency)
    assert kb.block_task(
        conn,
        dependency,
        reason="Waiting for upstream contract.",
        kind="dependency",
        expected_run_id=claimed.current_run_id,
    )

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []


def test_historical_block_backlog_is_not_supervised(conn):
    task_id = _blocked(conn, kind="recoverable", title="Old blocked work")
    conn.execute(
        "UPDATE task_runs SET ended_at = 1 WHERE task_id = ? AND outcome = 'blocked'",
        (task_id,),
    )
    conn.commit()

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []


def test_historical_backlog_does_not_starve_fresh_lower_priority_block(conn):
    stale = _blocked(conn, kind="recoverable", title="Old high-priority block")
    conn.execute("UPDATE tasks SET priority = 1000 WHERE id = ?", (stale,))
    conn.execute(
        "UPDATE task_runs SET ended_at = 1 WHERE task_id = ? AND outcome = 'blocked'",
        (stale,),
    )
    fresh = _blocked(conn, kind="recoverable", title="Fresh block")
    conn.commit()

    created = create_recovery_cards(
        conn,
        board="dev-team",
        config=_config(max_per_tick=1),
    )
    assert len(created) == 1
    supervisor = kb.get_task(conn, created[0])
    assert supervisor is not None
    assert fresh in (supervisor.body or "")


def test_board_allowlist_and_per_tick_cap_are_enforced(conn):
    _blocked(conn, kind="transient", title="First")
    _blocked(conn, kind="recoverable", title="Second")

    assert create_recovery_cards(conn, board="other", config=_config()) == []
    created = create_recovery_cards(
        conn,
        board="dev-team",
        config=_config(max_per_tick=1),
    )
    assert len(created) == 1


def test_created_supervisor_card_is_dispatchable_same_tick(conn, monkeypatch):
    from hermes_cli import profiles

    _blocked(conn, kind="recoverable", title="Dispatch recovery")
    created = create_recovery_cards(conn, board="dev-team", config=_config())
    assert len(created) == 1
    monkeypatch.setattr(profiles, "profile_exists", lambda name: name == "devintegrator")

    result = kb.dispatch_once(conn, board="dev-team", dry_run=True)

    assert any(task_id == created[0] for task_id, _assignee, _path in result.spawned)


def test_concurrent_ticks_create_only_one_supervisor_card(conn):
    from concurrent.futures import ThreadPoolExecutor

    blocked_id = _blocked(conn, kind="recoverable", title="Concurrent recovery")
    db_path = Path(conn.execute("PRAGMA database_list").fetchone()["file"])

    def run_tick():
        other = kb.connect(db_path)
        try:
            return create_recovery_cards(
                other,
                board="dev-team",
                config=_config(),
            )
        finally:
            other.close()

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(lambda _index: run_tick(), range(2)))

    assert sum(len(result) for result in results) == 1
    rows = conn.execute(
        "SELECT id FROM tasks WHERE idempotency_key LIKE ?",
        (f"adaptive-supervisor:dev-team:{blocked_id}:%",),
    ).fetchall()
    assert len(rows) == 1


def test_failure_fingerprint_distinguishes_progress_from_repeated_failure(conn):
    repeated = _blocked(conn, kind="recoverable", title="Repeated failure")
    assert kb.unblock_task(conn, repeated)
    retry = kb.claim_task(conn, repeated, claimer="devbuilder:retry")
    assert retry is not None
    assert kb.block_task(
        conn,
        repeated,
        reason="The same provider assertion still fails.",
        kind="recoverable",
        fingerprint="pytest:provider-boundary:assertion",
        expected_run_id=retry.current_run_id,
    )
    repeated_task = kb.get_task(conn, repeated)
    assert repeated_task is not None
    assert repeated_task.status == "triage"
    assert repeated_task.block_recurrences == kb.BLOCK_RECURRENCE_LIMIT

    progressed = _blocked(conn, kind="recoverable", title="Changed failure")
    assert kb.unblock_task(conn, progressed)
    retry = kb.claim_task(conn, progressed, claimer="devbuilder:retry")
    assert retry is not None
    assert kb.block_task(
        conn,
        progressed,
        reason="The provider path is fixed; a serializer assertion now fails.",
        kind="recoverable",
        fingerprint="pytest:serializer:assertion",
        expected_run_id=retry.current_run_id,
    )
    progressed_task = kb.get_task(conn, progressed)
    assert progressed_task is not None
    assert progressed_task.status == "blocked"
    assert progressed_task.block_recurrences == 1


def test_introducing_fingerprint_after_legacy_block_resets_streak(conn):
    task_id = kb.create_task(conn, title="Legacy failure", assignee="devbuilder")
    claimed = kb.claim_task(conn, task_id, claimer="devbuilder:first")
    assert claimed is not None
    assert kb.block_task(
        conn,
        task_id,
        reason="Legacy unclassified failure",
        kind="recoverable",
        expected_run_id=claimed.current_run_id,
    )
    assert kb.unblock_task(conn, task_id)
    retry = kb.claim_task(conn, task_id, claimer="devbuilder:retry")
    assert retry is not None
    assert kb.block_task(
        conn,
        task_id,
        reason="Now classified",
        kind="recoverable",
        fingerprint="pytest:classified",
        expected_run_id=retry.current_run_id,
    )
    task = kb.get_task(conn, task_id)
    assert task is not None
    assert task.status == "blocked"
    assert task.block_recurrences == 1


def test_supervisor_cards_do_not_recursively_supervise_themselves(conn):
    task_id = kb.create_task(
        conn,
        title="[SUPERVISOR] Recover something",
        assignee="devintegrator",
        created_by="adaptive-supervisor",
    )
    claimed = kb.claim_task(conn, task_id, claimer="devintegrator:test")
    assert claimed is not None
    assert kb.block_task(
        conn,
        task_id,
        reason="No safe recovery is possible.",
        kind="recoverable",
        expected_run_id=claimed.current_run_id,
    )

    assert create_recovery_cards(conn, board="dev-team", config=_config()) == []
