import { Link, useNavigate } from 'react-router-dom'
import { toast } from 'sonner'
import { TopicForm } from './components/TopicForm'
import type { TopicFormValues } from './components/RetryPolicyFields'
import { useCreateTopic } from './hooks/useCreateTopic'

export default function NewTopicPage() {
  const navigate = useNavigate()
  const createMutation = useCreateTopic()

  const handleSubmit = (values: TopicFormValues) => {
    createMutation.mutate(values, {
      onSuccess: () => {
        toast.success('Topic created')
        navigate('/topics')
      },
      onError: (err) => toast.error(`Failed to create topic: ${err.message}`),
    })
  }

  return (
    <div>
      <Link to="/topics" className="mb-4 inline-block text-sm text-gray-600 hover:text-gray-900">
        ← Back to topics
      </Link>
      <h2 className="mb-4 text-2xl font-semibold text-gray-900">Create Topic</h2>
      <TopicForm
        submitLabel="Create topic"
        onSubmit={handleSubmit}
        isSubmitting={createMutation.isPending}
      />
    </div>
  )
}
