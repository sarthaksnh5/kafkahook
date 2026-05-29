interface StatCardProps {
  label: string
  value: number
  color: 'default' | 'green' | 'red' | 'blue' | 'yellow' | 'gray'
}

const colorClasses: Record<StatCardProps['color'], string> = {
  default: 'border-gray-200 bg-white',
  green: 'border-green-200 bg-green-50',
  red: 'border-red-200 bg-red-50',
  blue: 'border-blue-200 bg-blue-50',
  yellow: 'border-yellow-200 bg-yellow-50',
  gray: 'border-gray-300 bg-gray-100',
}

export function StatCard({ label, value, color }: StatCardProps) {
  return (
    <div className={`rounded-lg border p-4 ${colorClasses[color]}`}>
      <p className="text-sm font-medium text-gray-600">{label}</p>
      <p className="mt-1 text-3xl font-semibold text-gray-900">{value.toLocaleString()}</p>
    </div>
  )
}
