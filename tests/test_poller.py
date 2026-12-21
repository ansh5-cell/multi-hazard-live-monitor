"""Tests for the pollers' shared change detection (no network or Kafka needed)."""

from producers.polling import find_new_or_changed as find_with_field
from producers.polling import remember_published as remember_with_field


def find_new_or_changed(features, last_seen):
    return find_with_field(features, last_seen, "updated")


def remember_published(features):
    return remember_with_field(features, "updated")


def feature(event_id, updated):
    return {"id": event_id, "properties": {"updated": updated}}


def test_everything_is_new_on_the_first_poll():
    features = [feature("a", 1), feature("b", 1)]
    assert find_new_or_changed(features, {}) == features


def test_unchanged_events_are_not_published_again():
    features = [feature("a", 1), feature("b", 1)]
    last_seen = remember_published(features)
    assert find_new_or_changed(features, last_seen) == []


def test_revised_events_are_published_again():
    last_seen = remember_published([feature("a", 1), feature("b", 1)])
    revised = feature("b", 2)  # USGS bumped "updated" for b
    assert find_new_or_changed([feature("a", 1), revised], last_seen) == [revised]


def test_events_that_leave_the_feed_are_forgotten():
    last_seen = remember_published([feature("old", 1)])
    last_seen = remember_published([feature("new", 1)])
    assert "old" not in last_seen
