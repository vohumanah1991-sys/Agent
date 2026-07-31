import { act, cleanup, fireEvent, render, screen } from '@testing-library/react'
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest'

import type { SessionInfo } from '@/hermes'
import { I18nProvider } from '@/i18n'
import { $collapsedSessionDateGroups } from '@/store/session-date-group-collapse'

import { SidebarSessionsSection } from './sessions-section'

const NOW = new Date(2026, 5, 18, 12, 0, 0)

const at = (day: number, hour: number, minute = 0): number =>
  Math.floor(new Date(2026, 5, day, hour, minute).getTime() / 1000)

const session = (id: string, lastActive: number): SessionInfo =>
  ({
    id,
    last_active: lastActive,
    message_count: 1,
    source: 'cli',
    started_at: lastActive,
    title: id,
    tool_call_count: 0
  }) as SessionInfo

const renderSection = (sessions: SessionInfo[]) =>
  render(
    <I18nProvider configClient={null} initialLocale="en">
      <SidebarSessionsSection
        activeSessionId={null}
        dateGroupScope="test-scope"
        emptyState={null}
        grouping="date"
        label="Sessions"
        onArchiveSession={vi.fn()}
        onDeleteSession={vi.fn()}
        onResumeSession={vi.fn()}
        onToggle={vi.fn()}
        onTogglePin={vi.fn()}
        open
        pinned={false}
        sessions={sessions}
      />
    </I18nProvider>
  )

describe('SidebarSessionsSection date group collapse', () => {
  beforeEach(() => {
    vi.useFakeTimers()
    vi.setSystemTime(NOW)
    act(() => $collapsedSessionDateGroups.set({}))
  })

  afterEach(() => {
    cleanup()
    vi.useRealTimers()
    $collapsedSessionDateGroups.set({})
  })

  it('keeps the recent head visible while persisting a labelled group toggle', () => {
    renderSection([
      session('Recent session', at(18, 11)),
      session('Yesterday session', at(17, 10)),
      session('Last week session', at(12, 10))
    ])

    expect(screen.getByText('Recent session')).not.toBeNull()
    expect(screen.getByText('Yesterday session')).not.toBeNull()

    fireEvent.click(screen.getByRole('button', { name: 'Collapse Yesterday' }))

    expect(screen.getByText('Recent session')).not.toBeNull()
    expect(screen.queryByText('Yesterday session')).toBeNull()
    expect(screen.getByText('Last week session')).not.toBeNull()
    expect(screen.getByRole('button', { name: 'Expand Yesterday' })).not.toBeNull()
    expect($collapsedSessionDateGroups.get()).toEqual({ 'test-scope': ['yesterday'] })

    fireEvent.click(screen.getByRole('button', { name: 'Expand Yesterday' }))

    expect(screen.getByText('Yesterday session')).not.toBeNull()
    expect($collapsedSessionDateGroups.get()).toEqual({})
  })
})
