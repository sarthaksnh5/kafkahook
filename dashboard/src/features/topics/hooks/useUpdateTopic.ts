import { useMutation, useQueryClient } from '@tanstack/react-query'
import { updateTopic } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'
import type { UpdateTopicRequest } from '../types'

interface UpdateTopicVariables {
  id: string
  payload: UpdateTopicRequest
}

export function useUpdateTopic() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: ({ id, payload }: UpdateTopicVariables) => updateTopic(id, payload),
    onError: (error: Error) => {
      console.error('Failed to update topic:', error.message)
    },
    onSuccess: (_data, variables) => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.topics.all })
      void queryClient.invalidateQueries({ queryKey: queryKeys.topics.detail(variables.id) })
    },
  })
}
