import { useMutation, useQueryClient } from '@tanstack/react-query'
import { cancelScheduledMessage } from '@/lib/api'
import { queryKeys } from '@/lib/queryKeys'

export function useCancelScheduled() {
  const queryClient = useQueryClient()

  return useMutation({
    mutationFn: (id: string) => cancelScheduledMessage(id),
    onError: (error: Error) => {
      console.error('Failed to cancel scheduled message:', error.message)
    },
    onSuccess: () => {
      void queryClient.invalidateQueries({ queryKey: queryKeys.scheduled.all })
    },
  })
}
