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

/**
 * Length in days of the window an `id_epoch` note describes
 * (effective_start..window_end inclusive), or null without a note.
 */
export function noteWindowDays(note) {
  if (!note) return null
  const start = Date.UTC(...isoParts(note.effective_start))
  const end = Date.UTC(...isoParts(note.window_end))
  return Math.round((end - start) / 86400000) + 1
}

function isoParts(iso) {
  const [y, m, d] = String(iso).split('-').map(Number)
  return [y, m - 1, d]
}
