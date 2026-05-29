import { Link, useNavigate, useParams } from 'react-router-dom'
import { toast } from 'sonner'
import { TopicForm } from './components/TopicForm'
import type { TopicFormValues } from './components/RetryPolicyFields'
import { useTopic } from './hooks/useTopic'
import { useUpdateTopic } from './hooks/useUpdateTopic'

export default function EditTopicPage() {
  const { id = '' } = useParams<{ id: string }>()
  const navigate = useNavigate()
  const { data: topic, isLoading, isError, error } = useTopic(id)
  const updateMutation = useUpdateTopic()

  if (isLoading) {
    return <div className="text-gray-600">Loading topic...</div>
  }

  if (isError) {
    return <div className="text-red-600">Error loading topic: {error.message}</div>
  }

  if (!topic) {
    return <div className="text-gray-600">Topic not found.</div>
  }

  const handleSubmit = (values: TopicFormValues) => {
    const payload: {
      max_retries: number
      retry_strategy: typeof values.retry_strategy
      retry_interval_seconds: number
      partition_count?: number
    } = {
      max_retries: values.max_retries,
      retry_strategy: values.retry_strategy,
      retry_interval_seconds: values.retry_interval_seconds,
    }

    if (values.partition_count > topic.partition_count) {
      payload.partition_count = values.partition_count
    }

    updateMutation.mutate(
      { id, payload },
      {
        onSuccess: () => {
          toast.success('Topic updated')
          navigate('/topics')
        },
        onError: (err) => toast.error(`Failed to update topic: ${err.message}`),
      },
    )
  }

  return (
    <div>
      <Link to="/topics" className="mb-4 inline-block text-sm text-gray-600 hover:text-gray-900">
        ← Back to topics
      </Link>
      <h2 className="mb-4 text-2xl font-semibold text-gray-900">Edit Topic</h2>
      <TopicForm
        isEdit
        minPartitions={topic.partition_count}
        defaultValues={{
          topic_name: topic.topic_name,
          partition_count: topic.partition_count,
          replication_factor: topic.replication_factor,
          max_retries: topic.max_retries,
          retry_strategy: topic.retry_strategy,
          retry_interval_seconds: topic.retry_interval_seconds,
        }}
        submitLabel="Save changes"
        onSubmit={handleSubmit}
        isSubmitting={updateMutation.isPending}
      />
    </div>
  )
}
