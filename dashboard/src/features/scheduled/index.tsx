import { toast } from 'sonner'
import { getDisplayTimezone, formatTimezoneLabel } from '@/lib/datetime'
import { ScheduledTable } from './components/ScheduledTable'
import { useCancelScheduled } from './hooks/useCancelScheduled'
import { useScheduledMessages } from './hooks/useScheduledMessages'

export default function ScheduledPage() {
  const { data, isLoading, isError, error } = useScheduledMessages()
  const cancelMutation = useCancelScheduled()

  if (isLoading) {
    return <div className="text-gray-600">Loading scheduled messages...</div>
  }

  if (isError) {
    return <div className="text-red-600">Error loading scheduled messages: {error.message}</div>
  }

  const handleCancel = (id: string) => {
    if (!window.confirm('Cancel this scheduled message?')) return
    cancelMutation.mutate(id, {
      onSuccess: () => toast.success('Scheduled message cancelled'),
      onError: (err) => toast.error(`Failed to cancel: ${err.message}`),
    })
  }

  return (
    <div>
      <h2 className="mb-2 text-2xl font-semibold text-gray-900">Scheduled Messages</h2>
      <p className="mb-4 text-sm text-gray-500">
        Kafka stores <code className="rounded bg-gray-100 px-1">scheduled_at</code> in UTC. Display
        timezone: {formatTimezoneLabel()} ({getDisplayTimezone()}). Set{' '}
        <code className="rounded bg-gray-100 px-1">VITE_DISPLAY_TIMEZONE</code> in dashboard{' '}
        <code className="rounded bg-gray-100 px-1">.env</code>.
      </p>
      <ScheduledTable
        messages={data?.data ?? []}
        onCancel={handleCancel}
        cancellingId={cancelMutation.isPending ? cancelMutation.variables : undefined}
      />
    </div>
  )
}
