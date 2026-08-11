import assert from 'node:assert/strict'

import { test } from 'vitest'

import { desktopBackendBaseEnv } from './desktop-backend-env'

test('desktop backend strips inherited gateway and delegated task context', () => {
  const result = desktopBackendBaseEnv({
    HERMES_DELEGATED_CHILD_CONTEXT: '1',
    HERMES_GATEWAY_SESSION: '1',
    HERMES_KANBAN_BOARD: 'dev-team',
    HERMES_KANBAN_TASK: 't_parent',
    HERMES_KANBAN_WORKSPACE: '/tmp/parent-worktree',
    HERMES_SESSION_CHAT_ID: '-100123',
    HERMES_SESSION_KEY: 'agent:main:telegram:group:-100123:9',
    HERMES_SESSION_THREAD_ID: '9',
    _HERMES_GATEWAY: '1',
    PATH: '/usr/bin',
    SAFE_SETTING: 'preserved'
  })

  assert.deepEqual(result, {
    PATH: '/usr/bin',
    SAFE_SETTING: 'preserved'
  })
})

test('desktop backend context scrub does not mutate the parent environment object', () => {
  const original = {
    HERMES_DELEGATED_CHILD_CONTEXT: '1',
    PATH: '/usr/bin'
  }

  desktopBackendBaseEnv(original)

  assert.equal(original.HERMES_DELEGATED_CHILD_CONTEXT, '1')
  assert.equal(original.PATH, '/usr/bin')
})
