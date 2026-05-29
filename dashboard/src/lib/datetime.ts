const configuredTimezone = import.meta.env.VITE_DISPLAY_TIMEZONE?.trim() || ''

/**
 * Returns the IANA timezone used for dashboard date/time display.
 * Falls back to the browser's local timezone when unset.
 */
export function getDisplayTimezone(): string {
  if (configuredTimezone) {
    return configuredTimezone
  }
  return Intl.DateTimeFormat().resolvedOptions().timeZone
}

/**
 * Returns a short timezone label such as IST or GMT.
 */
export function formatTimezoneLabel(timeZone?: string): string {
  const tz = timeZone ?? getDisplayTimezone()
  try {
    const parts = new Intl.DateTimeFormat('en-US', {
      timeZone: tz,
      timeZoneName: 'short',
    }).formatToParts(new Date())
    return parts.find((part) => part.type === 'timeZoneName')?.value ?? tz
  } catch {
    return tz
  }
}

/**
 * Formats an ISO timestamp in the configured display timezone.
 */
export function formatDateTime(isoDate: string, timeZone?: string): string {
  const tz = timeZone ?? getDisplayTimezone()
  try {
    return new Intl.DateTimeFormat(undefined, {
      timeZone: tz,
      dateStyle: 'medium',
      timeStyle: 'short',
    }).format(new Date(isoDate))
  } catch {
    return new Date(isoDate).toLocaleString()
  }
}

/**
 * Formats an ISO timestamp as UTC for developer tooltips.
 */
export function formatUtcIso(isoDate: string): string {
  return new Date(isoDate).toISOString()
}

/**
 * Relative time from now (timezone-independent).
 */
export function formatRelativeTime(isoDate: string): string {
  const target = new Date(isoDate).getTime()
  const now = Date.now()
  const diffMs = target - now
  const absMs = Math.abs(diffMs)
  const minutes = Math.round(absMs / 60_000)

  if (minutes < 1) return diffMs >= 0 ? 'in less than a minute' : 'less than a minute ago'
  if (minutes < 60) return diffMs >= 0 ? `in ${minutes}m` : `${minutes}m ago`

  const hours = Math.round(minutes / 60)
  if (hours < 48) return diffMs >= 0 ? `in ${hours}h` : `${hours}h ago`

  const days = Math.round(hours / 24)
  return diffMs >= 0 ? `in ${days}d` : `${days}d ago`
}

/**
 * Primary scheduled display: local configured time + relative hint.
 */
export function formatScheduledDisplay(isoDate: string): {
  primary: string
  secondary: string
  title: string
} {
  const label = formatTimezoneLabel()
  return {
    primary: `${formatDateTime(isoDate)} ${label}`,
    secondary: formatRelativeTime(isoDate),
    title: `UTC: ${formatUtcIso(isoDate)}`,
  }
}
