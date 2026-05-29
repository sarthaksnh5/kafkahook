export const queryKeys = {
  logs: {
    all: ['logs'] as const,
    list: (filters: unknown) => ['logs', 'list', filters] as const,
    detail: (id: string) => ['logs', 'detail', id] as const,
  },
  scheduled: {
    all: ['scheduled'] as const,
    list: () => ['scheduled', 'list'] as const,
  },
  topics: {
    all: ['topics'] as const,
    list: () => ['topics', 'list'] as const,
    detail: (id: string) => ['topics', 'detail', id] as const,
  },
  stats: {
    all: ['stats'] as const,
    summary: () => ['stats', 'summary'] as const,
  },
}
