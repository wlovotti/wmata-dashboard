/**
 * IdEpochNote (issue #294).
 *
 * One-line note shown on stop- and segment-level views whose window the API
 * clamped at an agency's id epoch (the day every stop id was renumbered).
 * `note` is the response's `id_epoch` block: `{ id_epoch, requested_start,
 * effective_start, window_end }` with ISO dates, or null/undefined when the
 * window was not clamped (renders nothing).
 */
import { formatIsoDate } from '../utils/isoDate'

function IdEpochNote({ note }) {
  if (!note) return null
  return (
    <p className="panel-note-xs id-epoch-note" role="note">
      Stop ids changed on {formatIsoDate(note.id_epoch)}. This view covers{' '}
      {formatIsoDate(note.effective_start)} onward.
    </p>
  )
}

export default IdEpochNote
