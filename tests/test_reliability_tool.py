"""Tests for the reliability test's message builder and checker (no Docker needed)."""

import json
from datetime import datetime, timezone

from tools.reliability_test import (
    build_test_messages,
    evaluate,
    expected_counts,
    split_into_batches,
)

NOW = datetime(2026, 12, 22, 8, 0, tzinfo=timezone.utc)


def test_message_counts_add_up():
    messages = build_test_messages("t1", NOW, event_count=100, duplicate_count=15, reordered_count=10)
    assert len(messages) == 100 + 15 + 10
    assert len({key for key, _ in messages}) == 100


def test_newer_version_is_sent_before_the_older_one():
    messages = build_test_messages("t1", NOW, event_count=20, duplicate_count=0, reordered_count=5)
    first_key = messages[0][0]
    versions = [envelope["payload"]["properties"]["updated"] for key, envelope in messages if key == first_key]
    assert versions[0] > versions[1]


def test_duplicates_are_exact_copies():
    messages = build_test_messages("t1", NOW, event_count=50, duplicate_count=5, reordered_count=0)
    as_text = [json.dumps(envelope, sort_keys=True) for _, envelope in messages]
    assert len(as_text) - len(set(as_text)) == 5


def test_test_events_are_weak_and_far_from_any_state():
    _, envelope = build_test_messages("t1", NOW, event_count=2500, duplicate_count=0, reordered_count=0)[-1]
    longitude, latitude, _ = envelope["payload"]["geometry"]["coordinates"]
    assert envelope["payload"]["properties"]["mag"] < 2.5  # severity 1: never in a cluster
    assert -151 <= longitude <= -144 and 9 <= latitude <= 16  # open Pacific south of Hawaii


def test_batches_cover_everything():
    batches = split_into_batches(list(range(10)), 4)
    assert sum(batches, []) == list(range(10))
    assert len(batches) == 4


def test_evaluate_passes_only_when_counts_match():
    expected = expected_counts(event_count=10, duplicate_count=2, reordered_count=1)
    perfect = {"stored": 10, "raw": 13, "quality_rows": 13, "revised": 1, "history": 10, "dead_letters": 0}
    assert all(row[3] for row in evaluate(perfect, expected))
    lost_one = dict(perfect, stored=9)
    assert not all(row[3] for row in evaluate(lost_one, expected))
