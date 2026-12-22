/**
 * RouteDiagnosisPanel's narrative section: absent when no narrative exists,
 * still visible when the request genuinely fails.
 */
import { render, screen, waitFor } from '@testing-library/react'
import { MemoryRouter } from 'react-router-dom'
import { vi } from 'vitest'
import RouteDiagnosisPanel from '../../src/components/RouteDiagnosisPanel'

// The panel only requests a narrative once it has something to diagnose.
const diagnostics = {
  segments: [],
  timepoints: [
    { direction_id: 0, timepoint_seq: 1, stop_id: '1', stop_name: 'Union Station', classification: 'ok' },
  ],
  direction_asymmetry: [],
}

/** Render the panel with the narrative endpoint answering `status`. */
function renderPanel(status) {
  const fetchMock = vi.fn((url) =>
    Promise.resolve(
      String(url).includes('/diagnosis')
        ? { ok: false, status, json: () => Promise.resolve({}) }
        : { ok: true, status: 200, json: () => Promise.resolve(diagnostics) },
    ),
  )
  vi.stubGlobal('fetch', fetchMock)
  render(
    <MemoryRouter>
      <RouteDiagnosisPanel routeId="D80" period="all" />
    </MemoryRouter>,
  )
  return fetchMock
}

/** Resolve once the narrative endpoint has been called. */
const narrativeRequested = (fetchMock) =>
  waitFor(() =>
    expect(fetchMock.mock.calls.some(([u]) => String(u).includes('/diagnosis'))).toBe(true),
  )

afterEach(() => vi.unstubAllGlobals())

describe('RouteDiagnosisPanel narrative', () => {
  test('shows no section when there is no narrative (404)', async () => {
    await narrativeRequested(renderPanel(404))
    await new Promise((r) => setTimeout(r, 20))
    expect(screen.queryByText('Narrative')).not.toBeInTheDocument()
  })

  test('still reports a real failure', async () => {
    await narrativeRequested(renderPanel(500))
    expect(await screen.findByText(/Error: HTTP 500/)).toBeVisible()
  })
})
