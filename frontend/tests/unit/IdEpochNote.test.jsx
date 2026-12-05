/**
 * IdEpochNote (issue #294): shown only when the API clamped the window at an id epoch.
 */
import { render, screen } from '@testing-library/react'
import { describe, it, expect } from 'vitest'
import IdEpochNote from '../../src/components/IdEpochNote'
import { formatIsoDate } from '../../src/utils/isoDate'

const note = {
  id_epoch: '2026-12-09',
  requested_start: '2026-11-20',
  effective_start: '2026-12-09',
  window_end: '2026-12-20',
}

describe('IdEpochNote', () => {
  it('states the epoch and the effective window start', () => {
    render(<IdEpochNote note={note} />)
    expect(screen.getByRole('note').textContent).toBe(
      'Stop ids changed on Dec 9, 2026. This view covers Dec 9, 2026 onward.',
    )
  })

  it('renders nothing when the window was not clamped', () => {
    const { container } = render(<IdEpochNote note={null} />)
    expect(container.firstChild).toBeNull()
    const { container: c2 } = render(<IdEpochNote />)
    expect(c2.firstChild).toBeNull()
  })

  it('formats ISO dates without timezone shifting', () => {
    expect(formatIsoDate('2027-01-01')).toBe('Jan 1, 2027')
  })
})
