import { StatCard } from './components/StatCard'
import { useStats } from './hooks/useStats'

export default function StatsPage() {
  const { data, isLoading, isError, error } = useStats()

  if (isLoading) {
    return <div className="text-gray-600">Loading stats...</div>
  }

  if (isError) {
    return <div className="text-red-600">Error loading stats: {error.message}</div>
  }

  return (
    <div>
      <h2 className="mb-4 text-2xl font-semibold text-gray-900">Delivery Stats</h2>
      <div className="grid grid-cols-1 gap-4 sm:grid-cols-2 lg:grid-cols-3">
        <StatCard label="Total" value={data?.total_deliveries ?? 0} color="default" />
        <StatCard label="Success" value={data?.success_count ?? 0} color="green" />
        <StatCard label="Failed" value={data?.failed_count ?? 0} color="red" />
        <StatCard label="Scheduled" value={data?.scheduled_count ?? 0} color="blue" />
        <StatCard label="Retrying" value={data?.retrying_count ?? 0} color="yellow" />
        <StatCard label="Dead" value={data?.dead_count ?? 0} color="gray" />
      </div>
    </div>
  )
}
