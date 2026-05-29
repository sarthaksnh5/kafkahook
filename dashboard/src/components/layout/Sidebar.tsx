import { NavLink } from 'react-router-dom'
import { Activity, CalendarClock, LayoutDashboard, ScrollText } from 'lucide-react'
import { useScheduledMessages } from '@/features/scheduled/hooks/useScheduledMessages'

const navItems = [
  { to: '/logs', label: 'Logs', icon: ScrollText, showBadge: false },
  { to: '/scheduled', label: 'Scheduled', icon: CalendarClock, showBadge: true },
  { to: '/topics', label: 'Topics', icon: LayoutDashboard, showBadge: false },
  { to: '/stats', label: 'Stats', icon: Activity, showBadge: false },
]

export function Sidebar() {
  const { data } = useScheduledMessages()
  const scheduledCount = data?.total ?? 0

  return (
    <aside className="flex h-full w-64 flex-col border-r border-gray-200 bg-gray-50">
      <div className="border-b border-gray-200 px-6 py-4">
        <span className="text-lg font-semibold text-gray-900">KafkaHook</span>
      </div>
      <nav className="flex flex-1 flex-col gap-1 p-4">
        {navItems.map(({ to, label, icon: Icon, showBadge }) => (
          <NavLink
            key={to}
            to={to}
            className={({ isActive }) =>
              [
                'flex items-center gap-3 rounded-md px-3 py-2 text-sm font-medium',
                isActive ? 'bg-gray-900 text-white' : 'text-gray-700 hover:bg-gray-100',
              ].join(' ')
            }
          >
            <Icon className="h-4 w-4" />
            <span className="flex-1">{label}</span>
            {showBadge && scheduledCount > 0 && (
              <span className="rounded-full bg-blue-600 px-2 py-0.5 text-xs font-semibold text-white">
                {scheduledCount}
              </span>
            )}
          </NavLink>
        ))}
      </nav>
    </aside>
  )
}
