/**
 * SystemTrend: for lower-is-better metrics (EWT, bunching) the arrow and sign
 * must follow the real change, with only the color carrying good vs bad.
 */
import { render, screen } from '@testing-library/react'
import { vi } from 'vitest'
import SystemTrend from '../../src/components/SystemTrend'

// recharts' ResponsiveContainer needs ResizeObserver, which jsdom lacks.
beforeAll(() => {
  vi.stubGlobal(
    'ResizeObserver',
    class {
      observe() {}
      unobserve() {}
      disconnect() {}
    },
  )
})
afterAll(() => vi.unstubAllGlobals())

/** 30 daily rows holding one constant value under `field`. */
const rows = (field, value) =>
  Array.from({ length: 30 }, (_, i) => ({
    date: `2026-11-${String(i + 1).padStart(2, '0')}`,
    [field]: value,
    data_quality: 'complete',
  }))

/** Render the four cards with the given EWT and bunching current/prior values. */
function renderTrend({ ewt, ewtPrior, bunching, bunchingPrior }) {
  render(
    <SystemTrend
      days={30}
      loading={false}
      error={null}
      trendData={{
        otp: { trend_data: rows('otp_percentage', 70), prior_window_value: 70, target_value: 75 },
        service_delivered: {
          trend_data: rows('service_delivered_ratio', 0.95),
          prior_window_value: 0.95,
          target_value: 0.95,
        },
        ewt: { trend_data: rows('ewt_seconds', ewt), prior_window_value: ewtPrior, target_value: 180 },
        bunching: {
          trend_data: rows('bunching_rate', bunching),
          prior_window_value: bunchingPrior,
          target_value: 0.04,
        },
      }}
    />,
  )
}

const GOOD = { color: '#0E8A6F' }
const BAD = { color: '#C8102E' }

describe('SystemTrend change arrows', () => {
  test('longer waits and more bunching point up, in the bad color', () => {
    renderTrend({ ewt: 165, ewtPrior: 128, bunching: 0.05, bunchingPrior: 0.04 })
    expect(screen.getByText('▲ +37s')).toHaveStyle(BAD)
    expect(screen.getByText('▲ +1.00 pp')).toHaveStyle(BAD)
  })

  test('shorter waits and less bunching point down, in the good color', () => {
    renderTrend({ ewt: 128, ewtPrior: 165, bunching: 0.04, bunchingPrior: 0.05 })
    expect(screen.getByText('▼ -37s')).toHaveStyle(GOOD)
    expect(screen.getByText('▼ -1.00 pp')).toHaveStyle(GOOD)
  })

  test('a small bunching drop reads as negative, not positive', () => {
    renderTrend({ ewt: 128, ewtPrior: 128, bunching: 0.0358, bunchingPrior: 0.0375 })
    expect(screen.getByText('→ -0.17 pp')).toBeVisible()
  })

  test('a change that rounds to zero carries no minus sign', () => {
    renderTrend({ ewt: 128, ewtPrior: 128.3, bunching: 0.04, bunchingPrior: 0.04001 })
    expect(screen.getByText('→ 0s')).toBeVisible()
    expect(screen.getByText('→ 0.00 pp')).toBeVisible()
  })
})
