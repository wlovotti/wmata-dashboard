/**
 * Each stop-/segment-level view renders the API's `id_epoch` note (issue #294).
 * One fixture per view: the response carries the block, the page shows it.
 */
import { render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { vi } from 'vitest'
import StopDiagnostic from '../../src/components/StopDiagnostic'
import PeriodDrilldown from '../../src/components/PeriodDrilldown'
import RouteDiagnosisPanel from '../../src/components/RouteDiagnosisPanel'
import SegmentDiagnostic from '../../src/components/SegmentDiagnostic'
import ScheduleAudit from '../../src/components/ScheduleAudit'
import { noteWindowDays } from '../../src/utils/isoDate'

const NOTE = {
  id_epoch: '2026-12-09',
  requested_start: '2026-11-20',
  effective_start: '2026-12-09',
  window_end: '2026-12-19',
}
const NOTE_TEXT = /Stop ids changed on Dec 9, 2026\. This view covers Dec 9, 2026 onward\./

// jsdom has no ResizeObserver, which recharts' <ResponsiveContainer> needs.
class ResizeObserver {
  observe() {}
  unobserve() {}
  disconnect() {}
}
globalThis.ResizeObserver = ResizeObserver

function mockFetch(routes) {
  vi.stubGlobal(
    'fetch',
    vi.fn((url) => {
      const u = String(url)
      const match = routes.find(([prefix]) => u.includes(prefix))
      const body = match ? match[1] : {}
      return Promise.resolve({
        ok: Boolean(match),
        status: match ? 200 : 404,
        json: () => Promise.resolve(body),
      })
    }),
  )
}

function renderInRouter(ui) {
  return render(<MemoryRouter>{ui}</MemoryRouter>)
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe('IdEpochNote wiring', () => {
  test('StopDiagnostic shows the note', async () => {
    mockFetch([
      [
        '/stops',
        {
          route_id: 'R1',
          days: 11,
          stops: [
            {
              direction_id: 0,
              stop_id: 'a',
              stop_sequence: 1,
              stop_name: 'A',
              median_deviation_sec: 10,
              otp_pct: 0.8,
              n_observations: 5,
            },
          ],
          id_epoch: NOTE,
        },
      ],
    ])
    renderInRouter(<StopDiagnostic routeId="R1" dayType="all" period="all" />)
    expect(await screen.findByText(NOTE_TEXT)).toBeTruthy()
  })

  test('PeriodDrilldown shows the note on the bunching-cause block', async () => {
    mockFetch([
      ['/period-drilldown', { service_date: '2026-12-15', day_type: 'weekday', ewt: [], bunching: [] }],
      [
        '/bunching-causes',
        {
          days: 11,
          n_bunched_pairs: 0,
          breakdown: {
            leader_late_only: { count: 0, pct: 0 },
            trailer_early_only: { count: 0, pct: 0 },
            both_off: { count: 0, pct: 0 },
            neither_off: { count: 0, pct: 0 },
            unknown: { count: 0, pct: 0 },
          },
          id_epoch: NOTE,
        },
      ],
    ])
    renderInRouter(<PeriodDrilldown routeId="R1" />)
    expect(await screen.findByText(NOTE_TEXT)).toBeTruthy()
  })

  test('RouteDiagnosisPanel shows the note', async () => {
    mockFetch([
      [
        '/diagnostic_profile',
        {
          route_id: 'R1',
          period: 'all',
          segments: [
            {
              direction_id: 0,
              from_seq: 1,
              to_seq: 2,
              from_stop_name: 'A',
              to_stop_name: 'B',
              mean_slip_sec: 60,
              cum_slip_sec: 60,
              n_observations: 10,
              is_timepoint: false,
            },
          ],
          timepoints: [],
          direction_asymmetry: [],
          id_epoch: NOTE,
        },
      ],
    ])
    renderInRouter(<RouteDiagnosisPanel routeId="R1" period="all" />)
    expect(await screen.findByText(NOTE_TEXT)).toBeTruthy()
  })

  test('SegmentDiagnostic shows the note and the effective lookback days', async () => {
    mockFetch([
      [
        '/api/segments',
        { period: 'all', lookback_days: 11, n_rows: 0, segments: [], id_epoch: NOTE },
      ],
    ])
    renderInRouter(<SegmentDiagnostic />)
    expect(await screen.findByText(NOTE_TEXT)).toBeTruthy()
    await waitFor(() => expect(screen.getByText(/over the last 11 days/)).toBeTruthy())
  })

  test('ScheduleAudit shows the note', async () => {
    mockFetch([
      ['/api/routes', { window: null, routes: [] }],
      [
        '/api/schedule-audit',
        { period: 'all', sign: 'all', lookback_days: 11, n_rows: 0, segments: [], id_epoch: NOTE },
      ],
    ])
    renderInRouter(<ScheduleAudit />)
    expect(await screen.findByText(NOTE_TEXT)).toBeTruthy()
  })

  test('no note block renders nothing extra', async () => {
    mockFetch([
      ['/api/routes', { window: null, routes: [] }],
      [
        '/api/schedule-audit',
        { period: 'all', sign: 'all', lookback_days: 30, n_rows: 0, segments: [], id_epoch: null },
      ],
    ])
    renderInRouter(<ScheduleAudit />)
    await screen.findByText('Schedule audit')
    expect(screen.queryByRole('note')).toBeNull()
  })

  test('noteWindowDays counts the clamped window inclusively', () => {
    expect(noteWindowDays(NOTE)).toBe(11)
    expect(noteWindowDays(null)).toBeNull()
  })
})
