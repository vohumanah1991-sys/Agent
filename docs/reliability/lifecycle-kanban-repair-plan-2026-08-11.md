# Hermes lifecycle and Kanban reliability repair plan — 2026-08-11

## Scope and release boundary

Source-only candidate based on `09663e8e0990916b9e34c823e85b9419ce8ac748` in the isolated worktree `hermes/reliability-provenance-kanban-20260811`. No live gateway, launchd job, Desktop backend, Photon runtime, configuration, provider, schedule, Kanban database, task, subscription, session, or message is changed by this work.

## Evidence-backed incident chronology (America/New_York)

The live gateway log, exit ledger, shutdown diagnostics, activation receipts, and launchd state support the following timeline. A planned-stop marker proves only that a marker existed; it does not prove which process sent SIGTERM. Signal-sender attribution is therefore intentionally not inferred.

| Time | Prior PID | Evidence | Classification |
|---|---:|---|---|
| 06:28:53–07:01:01 | 42466 | Internal `Restart requested` at 06:28:53; SIGTERM received 06:29:01; teardown never marked exit; next boot reports prior unclean death, no low-memory sample | **Proven internal lifecycle request**, followed by an externally delivered SIGTERM whose sender is unproven; final forced/unclean termination is **unknown**, not proven OOM |
| 09:12:36–09:15:17 | 53606 | SIGTERM accepted as planned only because a stop marker existed; no internal restart request; next boot reports unclean death | **Proven external SIGTERM**, sender unproven; final forced/unclean termination unknown |
| 09:20:49–09:23:18 | 12681 | Same pattern: planned marker + SIGTERM, no internal restart request, next boot reports unclean death | **Proven external SIGTERM**, sender unproven; final forced/unclean termination unknown |
| 10:05:45–10:06:36 | 65259 | Unreceipted SIGTERM, clean 3.51s teardown, exit code 1, launchd respawn | **Proven external SIGTERM**, sender unproven; not FD/OOM/crash |
| 10:09:23–10:09:40 | 72494 | Unreceipted SIGTERM, clean 0.53s teardown, exit code 1, launchd respawn | **Proven external SIGTERM**, sender unproven; not FD/OOM/crash |
| 10:12:35–10:13:33 | 76695 | SIGTERM treated as planned due marker; clean 3.82s teardown; no internal restart request; restart-interrupted boot chain reaches breaker on successor | **Proven external SIGTERM**, sender unproven |
| 10:16:09–10:19:58 | 81904 | SIGTERM treated as planned due marker; clean 3.49s teardown; no internal restart request; launchd respawn after delayed service demand | **Proven external SIGTERM**, sender unproven |

There is no same-day crash report and no lifecycle memory evidence proving OOM. Earlier source fixes cover FD exhaustion, lifecycle serialization/races, restart drain timeout alignment, self-restart/update paths, and compression fallback timing; those fixes do not prove the sender of the later SIGTERMs.

### Missing evidence

Future attribution requires a durable request receipt created before every authorized lifecycle signal, bound to target PID + process start token + operation ID + actor + reason, and cryptographically authenticated. The gateway must consume exactly one matching receipt. A SIGTERM without one must persist a visible incident. The current short-lived PID marker can be forged or left stale and carries no authenticated actor or operation identity. macOS shutdown context shows the gateway parent (`launchd`) rather than the original signal sender, and the current diagnostics do not capture an audit-token/signpost from the sender.

## Kanban audit snapshot

At 2026-08-11 11:04 ET the `dev-team` board had three live workers with current heartbeats, one ready task waiting behind the configured `max_spawn=3` cap, one first-class review task, six blocked tasks, and 26 dependency-gated todo tasks. Dispatcher events showed fresh claims/spawns/promotions/completions and the gateway log showed the adaptive supervisor creating recovery cards. Therefore the dispatcher and adaptive supervisor were functioning as configured at the snapshot; the earlier statement “no ready work” had become stale during the audit.

Blocked categories:

- `t_00d8625f`: human approval gate for push/PR; must not auto-recover.
- `t_e8791ed6`, `t_629b9163`, `t_71820c5e`: legacy `review-required:` sticky blocks; source/work is ready but the review lifecycle was modelled as a block, starving downstream reviewer children. These are review deadlocks, not safe auto-promotion candidates.
- `t_4ceba13a`: reviewer authorization needed for a fixture-only contract correction; human/review gate.
- `t_166330db`: recoverable source defects (profile-owned routing plus authoritative-refetch fixture); adaptive recovery has created a bounded specialist chain.
- Todo tasks are dependency-gated by nonterminal parents; they must not be promoted early.
- Today’s 40 crashed runs correlate heavily with gateway process deaths and clean worker exits without a terminal Kanban call. Repeated crash is an escalation condition after bounded reclaim, not an excuse to bypass gates.

`kanban_notify_subs` contained zero rows, so task-level notification machinery cannot notify anyone about this board. There is no persisted board-level incident/acknowledgement store. That is the silent-stall gap.

Two workflow defects are evidenced:

1. Legacy workers sticky-blocked implementation cards with `review-required:` while also relying on downstream reviewer children; the parent can never become terminal, so the reviewer can never promote.
2. Goal completion judgment rejected a valid TDD role handoff because the overall suite was intentionally red and ignored the card’s scoped role/continuation evidence. Manual completion was needed. Repeating an identical judge rejection currently has no durable loop fingerprint or escalation.

## Smallest coherent source design

### 1. Authenticated lifecycle provenance

- Add a profile-scoped lifecycle receipt ledger under `state/lifecycle-receipts/`.
- Generate a profile-scoped mode-0600 HMAC key on first authorized source invocation.
- Every source-authorized stop/restart/takeover writes a signed, fsync-backed receipt before signalling. Receipt fields: schema, operation ID, action, actor, reason, issuer PID/start token, target PID/start token, issued/expires timestamps, and HMAC.
- Gateway signal handling consumes exactly one valid, unexpired receipt matching its PID/start token and action. Marker presence alone is not authority.
- Persist every consumed authorization and every unreceipted SIGTERM as append-only lifecycle incident JSONL. Redact free text and never log secrets.
- Every source lifecycle sender fails closed when a receipt cannot be issued. Direct PID kills, launchd/systemd/s6 stops, Windows stop/restart, and orphan cleanup may not fall through to an unreceipted signal.
- Keep SIGINT as explicit foreground intent outside the service lifecycle-receipt path.

### 2. Single lifecycle owner

- Reuse the existing cross-process `LifecycleLock` as the sole mutation lock.
- Require the lock owner to mint the receipt and send the signal in the same critical section.
- The gateway’s in-band `/restart` and SIGUSR1 path mints its receipt in-process before setting restart state.
- Do not let drain-marker presence classify SIGTERM as planned; drain controls admission only.

### 3. Board-level escalation

- Add an idempotent `kanban_board_incidents` table to each board DB with stable fingerprint, condition class, task/run evidence, first/last seen, recurrence count, state (`open`, `acknowledged`, `resolved`), delivery cursor/state, and acknowledgement metadata.
- Coalesce by board and condition, limiting one active incident per condition (at most five active escalation messages per board) instead of one message per blocked task.
- Scanner conditions are deliberately bounded to situations Hermes cannot safely resolve: recovery exhausted, repeated crash/protocol violation, review/security/input gate, graph deadlock, and repeated identical completion-judge rejection.
- Adaptive recovery runs first. The scanner opens an incident only when no safe autonomous path remains.
- Gateway notifier sends unsent open incidents only to the configured Telegram home/admin destination. Delivery is at-least-once with a durable sent cursor; stable fingerprint deduplicates repeated ticks.
- `/kanban incident-ack <incident_id>` persists acknowledgement. An acknowledged incident stays quiet until its fingerprint materially changes; resolution closes it. Reoccurrence after resolution opens a new generation.
- No incident handler mutates task status, bypasses parent dependencies, clears security/review gates, or auto-promotes work.

### 4. Review and completion evidence

- Preserve first-class same-card review (`review_requested` / `changes_requested`) as the normal path.
- Route new worker attempts to `kanban_block(reason="review-required: …")` into first-class same-card review, preserving the gate without creating a sticky parent block.
- Diagnose already-persisted legacy `review-required:` parent/child deadlocks and escalate; do not rewrite their live graph automatically.
- Persist goal-judge rejection fingerprints as task events.
- Include structured, redacted completion evidence (summary, declared verification metadata, and validated continuation-card IDs) in judge input so it evaluates the card’s scoped role rather than the whole project.
- On a repeated identical rejection, do not bypass the judge. Convert the run to a `needs_input` completion-judge-loop block and create a board incident for human review.

## Test-first implementation order

1. Add failing tests for receipt authentication, PID/start-token binding, expiry, single consumption, unreceipted SIGTERM incident persistence, and lock ownership.
2. Add failing tests for board incident deduplication, acknowledgement, resolution/reopen, no-spam delivery selection, and the five allowed incident classes.
3. Add failing tests proving review/security/dependency gates are never auto-promoted.
4. Add failing tests for structured completion evidence and repeated identical judge rejection escalation without judge bypass.
5. Implement the minimum modules and integration points, then run focused lifecycle/Kanban/gateway suites and diff review.

## Controlled-release boundary

A later controlled release requires Isaac’s explicit approval for: merging/pushing, building or activating a release, changing any live config, restarting/reloading/kickstarting the gateway or launchd job, and sending a Telegram canary. Live verification must separately prove lifecycle receipt consumption/unreceipted-incident visibility, restart-loop prevention, board alert dedup/ack, and resolution of the blocked review/completion workflows. Until then this is only a source candidate.
