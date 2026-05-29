import { Link } from 'react-router-dom'
import type { TopicConfig } from '../types'

interface TopicsTableProps {
  topics: TopicConfig[]
  onDelete: (id: string) => void
  deletingId?: string
}

export function TopicsTable({ topics, onDelete, deletingId }: TopicsTableProps) {
  if (topics.length === 0) {
    return (
      <div className="rounded-md border border-gray-200 p-8 text-center text-gray-500">
        No topic configurations yet. Create one or sync from Kafka.
      </div>
    )
  }

  return (
    <div className="overflow-x-auto rounded-md border border-gray-200">
      <table className="min-w-full divide-y divide-gray-200 text-sm">
        <thead className="bg-gray-50">
          <tr>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Topic</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Partitions</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Replication</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Kafka status</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Max retries</th>
            <th className="px-4 py-3 text-left font-medium text-gray-600">Strategy</th>
            <th className="px-4 py-3 text-right font-medium text-gray-600">Actions</th>
          </tr>
        </thead>
        <tbody className="divide-y divide-gray-200 bg-white">
          {topics.map((topic) => (
            <tr key={topic.id}>
              <td className="px-4 py-3 font-medium">{topic.topic_name}</td>
              <td className="px-4 py-3">{topic.partition_count}</td>
              <td className="px-4 py-3">{topic.replication_factor}</td>
              <td className="px-4 py-3 capitalize">{topic.kafka_status}</td>
              <td className="px-4 py-3">{topic.max_retries}</td>
              <td className="px-4 py-3 capitalize">{topic.retry_strategy}</td>
              <td className="px-4 py-3 text-right">
                <div className="flex justify-end gap-2">
                  <Link
                    to={`/topics/${topic.id}/edit`}
                    className="rounded border border-gray-300 px-3 py-1 text-gray-700 hover:bg-gray-50"
                  >
                    Edit
                  </Link>
                  <button
                    type="button"
                    onClick={() => onDelete(topic.id)}
                    disabled={deletingId === topic.id}
                    className="rounded border border-red-300 px-3 py-1 text-red-700 hover:bg-red-50 disabled:opacity-50"
                  >
                    {deletingId === topic.id ? 'Deleting...' : 'Delete'}
                  </button>
                </div>
              </td>
            </tr>
          ))}
        </tbody>
      </table>
    </div>
  )
}
