import { renderHook, waitFor } from '@testing-library/react'
import { QueryClient, QueryClientProvider } from '@tanstack/react-query'
import { http, HttpResponse } from 'msw'
import type { ReactNode } from 'react'
import { describe, expect, it } from 'vitest'
import { server } from '@/test/setup'
import { useStats } from './useStats'

function createWrapper() {
  const queryClient = new QueryClient({
    defaultOptions: { queries: { retry: false } },
  })

  return function Wrapper({ children }: { children: ReactNode }) {
    return <QueryClientProvider client={queryClient}>{children}</QueryClientProvider>
  }
}

describe('useStats', () => {
  it('returns stats summary from API', async () => {
    const { result } = renderHook(() => useStats(), { wrapper: createWrapper() })

    await waitFor(() => expect(result.current.isSuccess).toBe(true))

    expect(result.current.data).toEqual({
      total_deliveries: 10,
      success_count: 7,
      failed_count: 1,
      scheduled_count: 1,
      retrying_count: 0,
      dead_count: 1,
    })
  })

  it('returns error state when API fails', async () => {
    server.use(
      http.get('*/api/v1/stats', () => {
        return HttpResponse.json({ error: 'server error' }, { status: 500 })
      }),
    )

    const { result } = renderHook(() => useStats(), { wrapper: createWrapper() })

    await waitFor(() => expect(result.current.isError).toBe(true))
    expect(result.current.error).toBeDefined()
  })
})
