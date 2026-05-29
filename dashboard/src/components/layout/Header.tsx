import { getDisplayTimezone, formatTimezoneLabel } from '@/lib/datetime'

export function Header() {
  const timezoneLabel = formatTimezoneLabel()
  const timezone = getDisplayTimezone()

  return (
    <header className="flex items-center justify-between border-b border-gray-200 bg-white px-6 py-4">
      <h1 className="text-xl font-semibold text-gray-900">KafkaHook Dashboard</h1>
      <p className="text-sm text-gray-500" title={`IANA timezone: ${timezone}`}>
        Times shown in {timezoneLabel}
      </p>
    </header>
  )
}
