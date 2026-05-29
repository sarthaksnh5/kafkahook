import { useMemo } from 'react'
import { useTopics } from './useTopics'

export function useTopic(id: string) {
  const { data, ...rest } = useTopics()
  const topic = useMemo(() => data?.find((item) => item.id === id), [data, id])
  return { data: topic, ...rest }
}
