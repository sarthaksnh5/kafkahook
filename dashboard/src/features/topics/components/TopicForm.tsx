import { zodResolver } from '@hookform/resolvers/zod'
import { FormProvider, useForm } from 'react-hook-form'
import { z } from 'zod'
import { RetryPolicyFields, type TopicFormValues } from './RetryPolicyFields'

const topicSchema = z.object({
  topic_name: z.string().min(1, 'Topic name is required'),
  partition_count: z.coerce.number().int().min(1, 'Must be at least 1').max(100, 'Max 100 partitions'),
  replication_factor: z.coerce.number().int().min(1, 'Must be at least 1'),
  max_retries: z.coerce.number().int().min(0, 'Must be 0 or greater'),
  retry_strategy: z.enum(['exponential', 'fixed']),
  retry_interval_seconds: z.coerce.number().int().min(1, 'Must be at least 1 second'),
})

const editSchema = z.object({
  topic_name: z.string().optional(),
  partition_count: z.coerce.number().int().min(1, 'Must be at least 1').max(100, 'Max 100 partitions'),
  replication_factor: z.coerce.number().optional(),
  max_retries: z.coerce.number().int().min(0, 'Must be 0 or greater'),
  retry_strategy: z.enum(['exponential', 'fixed']),
  retry_interval_seconds: z.coerce.number().int().min(1, 'Must be at least 1 second'),
})

interface TopicFormProps {
  defaultValues?: TopicFormValues
  submitLabel: string
  onSubmit: (values: TopicFormValues) => void
  isSubmitting?: boolean
  isEdit?: boolean
  minPartitions?: number
}

const defaultFormValues: TopicFormValues = {
  topic_name: '',
  partition_count: 6,
  replication_factor: 1,
  max_retries: 3,
  retry_strategy: 'exponential',
  retry_interval_seconds: 30,
}

export function TopicForm({ defaultValues, submitLabel, onSubmit, isSubmitting, isEdit, minPartitions = 1 }: TopicFormProps) {
  const methods = useForm<TopicFormValues>({
    resolver: zodResolver(isEdit ? editSchema : topicSchema),
    defaultValues: defaultValues ?? defaultFormValues,
  })

  const {
    register,
    handleSubmit,
    formState: { errors },
  } = methods

  return (
    <FormProvider {...methods}>
      <form onSubmit={handleSubmit(onSubmit)} className="space-y-6 rounded-lg border border-gray-200 p-6">
        <label className="flex flex-col gap-1 text-sm">
          <span className="font-medium text-gray-700">Topic name</span>
          <input
            type="text"
            disabled={isEdit}
            {...register('topic_name')}
            className="rounded-md border border-gray-300 px-3 py-2 disabled:bg-gray-100"
          />
          {errors.topic_name && (
            <span className="text-xs text-red-600">{errors.topic_name.message}</span>
          )}
          {isEdit && (
            <span className="text-xs text-gray-500">Kafka topic name cannot be changed after creation.</span>
          )}
        </label>

        <div className="grid grid-cols-1 gap-4 sm:grid-cols-2">
          <label className="flex flex-col gap-1 text-sm">
            <span className="font-medium text-gray-700">Partitions</span>
            <input
              type="number"
              min={isEdit ? minPartitions : 1}
              max={100}
              disabled={false}
              {...register('partition_count', { valueAsNumber: true })}
              className="rounded-md border border-gray-300 px-3 py-2"
            />
            {errors.partition_count && (
              <span className="text-xs text-red-600">{errors.partition_count.message}</span>
            )}
            <span className="text-xs text-gray-500">
              {isEdit
                ? 'You can only increase partitions. More partitions = more parallel Kafka consumption and delivery workers.'
                : 'Set at create time. Controls Kafka parallelism and max delivery workers for this topic.'}
            </span>
          </label>
          <label className="flex flex-col gap-1 text-sm">
            <span className="font-medium text-gray-700">Replication factor</span>
            <input
              type="number"
              min={1}
              disabled={isEdit}
              {...register('replication_factor', { valueAsNumber: true })}
              className="rounded-md border border-gray-300 px-3 py-2 disabled:bg-gray-100"
            />
            {errors.replication_factor && (
              <span className="text-xs text-red-600">{errors.replication_factor.message}</span>
            )}
            <span className="text-xs text-gray-500">
              Kafka copies per partition. Use 1 for local dev; match broker count in production.
            </span>
          </label>
        </div>

        <RetryPolicyFields />

        <button
          type="submit"
          disabled={isSubmitting}
          className="rounded-md bg-gray-900 px-4 py-2 text-sm font-medium text-white hover:bg-gray-800 disabled:opacity-50"
        >
          {isSubmitting ? 'Saving...' : submitLabel}
        </button>
      </form>
    </FormProvider>
  )
}
