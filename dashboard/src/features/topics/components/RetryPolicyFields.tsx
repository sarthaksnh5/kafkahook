import { useFormContext } from 'react-hook-form'
import type { RetryStrategy } from '@/types/common'

export interface TopicFormValues {
  topic_name: string
  partition_count: number
  replication_factor: number
  max_retries: number
  retry_strategy: RetryStrategy
  retry_interval_seconds: number
}

export function RetryPolicyFields() {
  const {
    register,
    formState: { errors },
  } = useFormContext<TopicFormValues>()

  return (
    <div className="grid grid-cols-1 gap-4 sm:grid-cols-3">
      <label className="flex flex-col gap-1 text-sm">
        <span className="font-medium text-gray-700">Max retries</span>
        <input
          type="number"
          min={0}
          {...register('max_retries', { valueAsNumber: true })}
          className="rounded-md border border-gray-300 px-3 py-2"
        />
        {errors.max_retries && (
          <span className="text-xs text-red-600">{errors.max_retries.message}</span>
        )}
      </label>
      <label className="flex flex-col gap-1 text-sm">
        <span className="font-medium text-gray-700">Retry strategy</span>
        <select
          {...register('retry_strategy')}
          className="rounded-md border border-gray-300 px-3 py-2"
        >
          <option value="fixed">Fixed</option>
          <option value="exponential">Exponential</option>
        </select>
        {errors.retry_strategy && (
          <span className="text-xs text-red-600">{errors.retry_strategy.message}</span>
        )}
      </label>
      <label className="flex flex-col gap-1 text-sm">
        <span className="font-medium text-gray-700">Retry interval (seconds)</span>
        <input
          type="number"
          min={1}
          {...register('retry_interval_seconds', { valueAsNumber: true })}
          className="rounded-md border border-gray-300 px-3 py-2"
        />
        {errors.retry_interval_seconds && (
          <span className="text-xs text-red-600">{errors.retry_interval_seconds.message}</span>
        )}
      </label>
    </div>
  )
}
