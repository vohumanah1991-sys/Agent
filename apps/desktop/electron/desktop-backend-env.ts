/**
 * Build the environment inherited by a Desktop-owned Hermes backend.
 *
 * Hermes Desktop can be opened from a gateway terminal or delegated Kanban
 * worker.  Those parents intentionally carry per-turn authorization and
 * routing markers.  A long-lived Desktop backend is a new top-level owner, so
 * inheriting those markers makes ordinary UI requests behave like delegated
 * child work (for example, Kanban board reads can attempt a migration and be
 * rejected as a child mutation).
 */

const DESKTOP_BACKEND_CONTEXT_KEYS = [
  'HERMES_CRON_SESSION',
  'HERMES_DELEGATED_CHILD_CONTEXT',
  'HERMES_GATEWAY_SESSION',
  'HERMES_KANBAN_BOARD',
  'HERMES_KANBAN_CLAIM_LOCK',
  'HERMES_KANBAN_RUN_ID',
  'HERMES_KANBAN_TASK',
  'HERMES_KANBAN_WORKSPACE',
  'HERMES_SESSION_ASYNC_DELIVERY',
  'HERMES_SESSION_CHAT_ID',
  'HERMES_SESSION_CHAT_NAME',
  'HERMES_SESSION_CHAT_TYPE',
  'HERMES_SESSION_ID',
  'HERMES_SESSION_KEY',
  'HERMES_SESSION_MESSAGE_ID',
  'HERMES_SESSION_PLATFORM',
  'HERMES_SESSION_PROFILE',
  'HERMES_SESSION_SCOPE_ID',
  'HERMES_SESSION_SOURCE',
  'HERMES_SESSION_THREAD_ID',
  'HERMES_SESSION_USER_ID',
  'HERMES_SESSION_USER_NAME',
  '_HERMES_GATEWAY'
] as const

export function desktopBackendBaseEnv(
  parentEnv: Readonly<Record<string, string | undefined>>
): Record<string, string | undefined> {
  const childEnv = { ...parentEnv }

  for (const key of DESKTOP_BACKEND_CONTEXT_KEYS) {
    delete childEnv[key]
  }

  return childEnv
}
