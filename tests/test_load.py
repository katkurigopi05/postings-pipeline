"""Unit tests for consumer/load.py idempotent upsert logic using a fake cursor."""

from __future__ import annotations

import json
import re
from typing import Any, Iterable, Mapping

import pytest

from consumer.load import (
    CREATE_RAW_SCHEMA_SQL,
    CREATE_RAW_TABLE_SQL,
    UPSERT_POSTING_SQL,
    ensure_raw_table,
    parse_posting_payload,
    upsert_postings,
)
from producer.events import generate_events


class FakeCursor:
    """In-memory cursor double enforcing ON CONFLICT (event_id) DO NOTHING."""

    def __init__(self) -> None:
        self.executed_sql: list[str] = []
        self.rows_by_event_id: dict[str, dict[str, Any]] = {}

    def execute(self, sql: str, params: Mapping[str, Any] | None = None) -> None:
        self.executed_sql.append(sql)
        if params is not None:
            self._apply_upsert(sql, params)

    def executemany(
        self, sql: str, seq_of_params: Iterable[Mapping[str, Any]]
    ) -> None:
        self.executed_sql.append(sql)
        for params in seq_of_params:
            self._apply_upsert(sql, params)

    def _apply_upsert(self, sql: str, params: Mapping[str, Any]) -> None:
        normalized = re.sub(r"\s+", " ", sql).strip().upper()
        event_id = str(params["event_id"])
        if "ON CONFLICT (EVENT_ID) DO NOTHING" in normalized:
            if event_id not in self.rows_by_event_id:
                self.rows_by_event_id[event_id] = dict(params)
            return

        if event_id in self.rows_by_event_id:
            raise RuntimeError(f"Duplicate primary key: {event_id}")
        self.rows_by_event_id[event_id] = dict(params)


def test_upsert_sql_declares_idempotent_conflict_clause() -> None:
    normalized = re.sub(r"\s+", " ", UPSERT_POSTING_SQL).strip().upper()
    assert "INSERT INTO RAW.POSTINGS" in normalized
    assert "ON CONFLICT (EVENT_ID) DO NOTHING" in normalized


def test_upsert_postings_is_idempotent_across_retries() -> None:
    events = generate_events(10, seed=42)
    records = [parse_posting_payload(e.to_json().encode("utf-8")) for e in events]
    cursor = FakeCursor()

    first_submitted = upsert_postings(cursor, records)
    second_submitted = upsert_postings(cursor, records)

    assert first_submitted == 10
    assert second_submitted == 10
    assert len(cursor.rows_by_event_id) == 10
    assert set(cursor.rows_by_event_id) == {e.event_id for e in events}


def test_upsert_postings_deduplicates_within_batch_and_appends_new_ids() -> None:
    batch_a = [
        parse_posting_payload(e.to_json()) for e in generate_events(5, seed=1)
    ]
    batch_b = [
        parse_posting_payload(e.to_json()) for e in generate_events(3, seed=2)
    ]
    cursor = FakeCursor()

    # Duplicate every record inside the first batch, then send overlapping + new records.
    upsert_postings(cursor, batch_a + batch_a)
    assert len(cursor.rows_by_event_id) == 5

    upsert_postings(cursor, batch_a[:2] + batch_b)
    assert len(cursor.rows_by_event_id) == 8


def test_ensure_raw_table_runs_schema_and_table_ddl() -> None:
    cursor = FakeCursor()
    ensure_raw_table(cursor)

    assert cursor.executed_sql == [CREATE_RAW_SCHEMA_SQL, CREATE_RAW_TABLE_SQL]


def test_parse_posting_payload_validates_required_fields() -> None:
    event = generate_events(1, seed=42)[0]
    parsed = parse_posting_payload(event.to_json().encode("utf-8"))

    assert parsed["event_id"] == event.event_id
    assert json.loads(parsed["skills"]) == event.skills

    with pytest.raises(ValueError, match="missing required fields"):
        parse_posting_payload(json.dumps({"event_id": "abc"}))

    bad_skills = event.to_dict()
    bad_skills["skills"] = "Python,SQL"
    with pytest.raises(ValueError, match="must be a list"):
        parse_posting_payload(json.dumps(bad_skills))
