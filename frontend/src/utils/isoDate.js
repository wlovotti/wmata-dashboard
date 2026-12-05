const MONTHS = [
  'Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun',
  'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec',
]

/** Format an ISO `YYYY-MM-DD` date as "Dec 9, 2026" (no timezone shifting). */
export function formatIsoDate(iso) {
  const [y, m, d] = String(iso).split('-').map(Number)
  if (!y || !m || !d) return String(iso)
  return `${MONTHS[m - 1]} ${d}, ${y}`
}
