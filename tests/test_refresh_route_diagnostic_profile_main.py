"""Wiring of ``refresh_route_diagnostic_profile.main`` to the id-epoch clamp (issue #294)."""

import sys
from datetime import date

import pytest

import pipelines.refresh_route_diagnostic_profile as pipeline
from src.agency_config import load_agency_config

pytestmark = pytest.mark.smoke


class _FakeSession:
    """Session stand-in: the pipeline only commits, rolls back and closes."""

    def commit(self):
        """No-op."""

    def rollback(self):
        """No-op."""

    def close(self):
        """No-op."""


def test_main_passes_wmata_epochs_and_one_stamp_to_every_route(monkeypatch):
    """The agency config's id epochs and a single run-wide stamp reach each refresh_for_route."""
    calls = []

    def _fake_refresh(db, route_id, service_date_range, id_epochs=(), computed_at=None):
        """Record the arguments and return zero counts."""
        calls.append((route_id, service_date_range, id_epochs, computed_at))
        return {"segments": 0, "timepoints": 0, "directions": 0}

    monkeypatch.setattr(sys, "argv", ["refresh_route_diagnostic_profile"])
    monkeypatch.setattr(pipeline, "get_session", lambda: _FakeSession())
    monkeypatch.setattr(pipeline, "_list_active_route_ids", lambda db: ["R1", "R2"])
    monkeypatch.setattr(pipeline, "refresh_for_route", _fake_refresh)
    monkeypatch.setattr(pipeline, "load_dotenv", lambda: None)

    assert pipeline.main() == 0

    expected = load_agency_config("wmata").id_epochs
    assert date(2026, 12, 9) in expected
    assert [c[0] for c in calls] == ["R1", "R2"]
    assert all(c[2] == expected for c in calls)
    assert calls[0][3] is not None and len({c[3] for c in calls}) == 1
