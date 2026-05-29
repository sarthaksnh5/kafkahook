import { http, HttpResponse } from 'msw'

export const handlers = [
  http.get('*/api/v1/stats', () => {
    return HttpResponse.json({
      total_deliveries: 10,
      success_count: 7,
      failed_count: 1,
      scheduled_count: 1,
      retrying_count: 0,
      dead_count: 1,
    })
  }),
]
