import { useMutation, useQueryClient } from '@tanstack/react-query'
import { deleteTopic } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'
import type { TopicConfig } from '../types'

export function useDeleteTopic() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (id: string) => deleteTopic(id),
    onMutate: async (id: string) => {
      await queryClient.cancelQueries({ queryKey: queryKeys.topics.all })
      const previous = queryClient.getQueryData<TopicConfig[]>(queryKeys.topics.list())
      queryClient.setQueryData<TopicConfig[]>(queryKeys.topics.list(), (old) =>
        old?.filter((topic) => topic.id !== id),
      )
      return { previous }
    },
    onError: (error: Error, _id, context) => {
      if (context?.previous) {
        queryClient.setQueryData(queryKeys.topics.list(), context.previous)
      }
      console.error('Failed to delete topic:', error.message)
    },
    onSettled: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.topics.all })
    },
  })
}
