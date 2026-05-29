import { useState } from 'react'

export interface PaginationState {
  page: number
  pageSize: number
  offset: number
}

export interface UsePaginationResult {
  page: number
  pageSize: number
  offset: number
  setPage: (page: number) => void
  setPageSize: (pageSize: number) => void
}

export function usePagination(initialPageSize = 20): UsePaginationResult {
  const [page, setPage] = useState(1)
  const [pageSize, setPageSize] = useState(initialPageSize)

  return {
    page,
    pageSize,
    offset: (page - 1) * pageSize,
    setPage,
    setPageSize,
  }
}
