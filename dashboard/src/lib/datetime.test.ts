import { describe, expect, it, vi } from 'vitest'
import {
  formatDateTime,
  formatRelativeTime,
  formatScheduledDisplay,
  formatTimezoneLabel,
  formatUtcIso,
  getDisplayTimezone,
} from './datetime'

describe('datetime', () => {
  it('formatRelativeTime returns future hours', () => {
    vi.useFakeTimers()
    vi.setSystemTime(new Date('2026-05-29T06:38:00Z'))

    expect(formatRelativeTime('2026-05-29T11:38:00Z')).toBe('in 5h')

    vi.useRealTimers()
  })

  it('formatUtcIso preserves UTC instant', () => {
    expect(formatUtcIso('2026-05-29T11:38:00Z')).toBe('2026-05-29T11:38:00.000Z')
  })

  it('formatScheduledDisplay includes configured timezone label', () => {
    const result = formatScheduledDisplay('2026-05-29T11:38:00Z')
    expect(result.primary).toContain('2026')
    expect(result.secondary).toMatch(/^in \d+h$/)
    expect(result.title).toContain('2026-05-29T11:38:00')
  })

  it('getDisplayTimezone returns a non-empty string', () => {
    expect(getDisplayTimezone()).not.toBe('')
  })

  it('formatTimezoneLabel returns a short label', () => {
    expect(formatTimezoneLabel('UTC')).toBeTruthy()
  })

  it('formatDateTime formats with explicit UTC timezone', () => {
    const formatted = formatDateTime('2026-05-29T11:38:00Z', 'UTC')
    expect(formatted).toContain('2026')
    expect(formatted).toContain('11:38')
  })
})
