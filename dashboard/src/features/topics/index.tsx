import { Link } from 'react-router-dom'
import { toast } from 'sonner'
import { TopicsTable } from './components/TopicsTable'
import { useDeleteTopic } from './hooks/useDeleteTopic'
import { useSyncTopics } from './hooks/useSyncTopics'
import { useTopics } from './hooks/useTopics'

export default function TopicsPage() {
  const { data, isLoading, isError, error } = useTopics()
  const deleteMutation = useDeleteTopic()
  const syncMutation = useSyncTopics()

  if (isLoading) {
    return <div className="text-gray-600">Loading topics...</div>
  }

  if (isError) {
    return <div className="text-red-600">Error loading topics: {error.message}</div>
  }

  const handleDelete = (id: string) => {
    if (!window.confirm('Delete this topic and its Kafka topic? Delivery logs are kept.')) return
    deleteMutation.mutate(id, {
      onSuccess: () => toast.success('Topic deleted'),
      onError: (err) => toast.error(`Failed to delete topic: ${err.message}`),
    })
  }

  const handleSync = () => {
    syncMutation.mutate(undefined, {
      onSuccess: (result) => {
        const parts: string[] = []
        if (result.imported > 0) parts.push(`imported ${result.imported}`)
        if (result.updated > 0) parts.push(`updated ${result.updated}`)
        toast.success(parts.length > 0 ? `Sync complete: ${parts.join(', ')}` : 'Sync complete: no changes')
      },
      onError: (err) => toast.error(`Failed to sync topics: ${err.message}`),
    })
  }

  return (
    <div>
      <div className="mb-4 flex items-center justify-between">
        <h2 className="text-2xl font-semibold text-gray-900">Topic Configuration</h2>
        <div className="flex gap-2">
          <button
            type="button"
            onClick={handleSync}
            disabled={syncMutation.isPending}
            className="rounded-md border border-gray-300 px-4 py-2 text-sm font-medium text-gray-700 hover:bg-gray-50 disabled:opacity-50"
          >
            {syncMutation.isPending ? 'Syncing...' : 'Sync from Kafka'}
          </button>
          <Link
            to="/topics/new"
            className="rounded-md bg-gray-900 px-4 py-2 text-sm font-medium text-white hover:bg-gray-800"
          >
            New topic
          </Link>
        </div>
      </div>
      <TopicsTable
        topics={data ?? []}
        onDelete={handleDelete}
        deletingId={deleteMutation.isPending ? deleteMutation.variables : undefined}
      />
    </div>
  )
}
