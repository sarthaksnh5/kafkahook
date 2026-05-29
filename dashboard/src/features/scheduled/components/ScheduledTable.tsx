import { formatScheduledDisplay } from '@/lib/datetime'
import type { ScheduledMessage } from '../types'

interface ScheduledTableProps {
  messages: ScheduledMessage[]
  onCancel: (id: string) => void
  cancellingId?: string
}

export function ScheduledTable({ messages, onCancel, cancellingId }: ScheduledTableProps) {
  if (messages.length === 0) {
    return (
      <div className="rounded-md border border-gray-200 p-8 text-center text-gray-500">
        No scheduled messages.
      </div>
    )
  }

  return (
    <div className="overflow-x-auto rounded-md border border-gray-200">
      <table className="min-w-full divide-y divide-gray-200 text-sm">
        <thead className="bg-gray-50">
          <tr>
            <th className="px-4 py-3 text-left font-medium text-gray-600">ID</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">URL</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Method</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Scheduled</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Topic</th>
            <th className="px-4 py-3 text-right font-medium text-gray-600">Actions</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-gray-200 bg-white">
          {messages.map((msg) => {
            const scheduled = formatScheduledDisplay(msg.scheduled_at)
            return (
              <tr key={msg.id}>
                <td className="max-w-[8rem] truncate px-4 py-3 font-mono text-xs" title={msg.id}>
                  {msg.id}
                </td>
                <td className="max-w-xs truncate px-4 py-3 font-mono text-xs">{msg.message.url}</td>
                <td className="px-4 py-3">{msg.message.method}</td>
                <td className="px-4 py-3" title={scheduled.title}>
                  <div className="font-medium text-gray-900">{scheduled.primary}</div>
                  <div className="text-xs text-gray-500">{scheduled.secondary}</div>
                </td>
                <td className="px-4 py-3">{msg.topic}</td>
                <td className="px-4 py-3 text-right">
                  <button
                    type="button"
                    onClick={() => onCancel(msg.id)}
                    disabled={cancellingId === msg.id}
                    className="rounded border border-red-300 px-3 py-1 text-red-700 hover:bg-red-50 disabled:opacity-50"
                  >
                    {cancellingId === msg.id ? 'Cancelling...' : 'Cancel'}
                  </button>
                </td>
              </tr>
            )
          })}
        </tbody>
      </table>
    </div>
  )
}
