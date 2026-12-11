"""Unit tests for the synthetic job-posting event generator."""

from __future__ import annotations

import json
from datetime import datetime

import pytest

from producer.events import (
    ROLES,
    WORK_MODES,
    generate_events,
)


def test_generate_events_is_deterministic_for_same_seed() -> None:
    first = generate_events(25, seed=42)
    second = generate_events(25, seed=42)

    assert first == second
    assert [e.to_json() for e in first] == [e.to_json() for e in second]


def test_generate_events_varies_across_different_seeds() -> None:
    batch_a = generate_events(15, seed=42)
    batch_b = generate_events(15, seed=99)

    assert [e.event_id for e in batch_a] != [e.event_id for e in batch_b]


def test_generated_events_are_valid_and_json_serializable() -> None:
    events = generate_events(50, seed=7)

    assert len(events) == 50
    event_ids = {event.event_id for event in events}
    assert len(event_ids) == 50

    for event in events:
        event.validate()
        assert event.role in ROLES
        assert event.work_mode in WORK_MODES
        assert 2 <= len(event.skills) <= 5
        assert len(event.skills) == len(set(event.skills))
        assert event.salary_min_usd > 0
        assert event.salary_max_usd >= event.salary_min_usd

        decoded = json.loads(event.to_json())
        assert decoded["event_id"] == event.event_id
        assert decoded["skills"] == event.skills


def test_generated_events_span_multiple_calendar_days() -> None:
    events = generate_events(60, seed=42, spread_days=14)
    distinct_dates = {
        datetime.fromisoformat(event.posted_at).date() for event in events
    }

    assert len(distinct_dates) >= 5


def test_generate_events_rejects_invalid_arguments() -> None:
    with pytest.raises(ValueError):
        generate_events(-1, seed=42)

    with pytest.raises(ValueError):
        generate_events(5, seed=42, spread_days=0)
