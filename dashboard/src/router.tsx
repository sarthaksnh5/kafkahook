import { lazy, Suspense } from 'react'
import { createBrowserRouter, Navigate } from 'react-router-dom'
import { Shell } from '@/components/layout/Shell'

const LogsPage = lazy(() => import('@/features/logs'))
const LogDetailPage = lazy(() => import('@/features/logs/detail'))
const ScheduledPage = lazy(() => import('@/features/scheduled'))
const TopicsPage = lazy(() => import('@/features/topics'))
const NewTopicPage = lazy(() => import('@/features/topics/new'))
const EditTopicPage = lazy(() => import('@/features/topics/edit'))
const StatsPage = lazy(() => import('@/features/stats'))

function PageLoader() {
  return <div>Loading page...</div>
}

function LazyPage({ children }: { children: React.ReactNode }) {
  return <Suspense fallback={<PageLoader />}>{children}</Suspense>
}

export const router = createBrowserRouter([
  {
    path: '/',
    element: <Shell />,
    children: [
      { index: true, element: <Navigate to="/logs" replace /> },
      {
        path: 'logs',
        element: (
          <LazyPage>
            <LogsPage />
          </LazyPage>
        ),
      },
      {
        path: 'logs/:id',
        element: (
          <LazyPage>
            <LogDetailPage />
          </LazyPage>
        ),
      },
      {
        path: 'scheduled',
        element: (
          <LazyPage>
            <ScheduledPage />
          </LazyPage>
        ),
      },
      {
        path: 'topics',
        element: (
          <LazyPage>
            <TopicsPage />
          </LazyPage>
        ),
      },
      {
        path: 'topics/new',
        element: (
          <LazyPage>
            <NewTopicPage />
          </LazyPage>
        ),
      },
      {
        path: 'topics/:id/edit',
        element: (
          <LazyPage>
            <EditTopicPage />
          </LazyPage>
        ),
      },
      {
        path: 'stats',
        element: (
          <LazyPage>
            <StatsPage />
          </LazyPage>
        ),
      },
      {
        path: '*',
        element: <div>404 — Page not found</div>,
      },
    ],
  },
])
