"""Prints a data quality report for the last 24 hours and saves it as Markdown.

Run from the project root:  python -m processor.quality_report
(or for a different window: python -m processor.quality_report --hours 6)

It answers three questions:
1. Of the messages each source sent, how many passed the rules and were stored?
2. When messages failed or were skipped, why?
3. Is every feed still delivering, or has one gone quiet?
"""

import argparse
from datetime import datetime, timezone
from pathlib import Path

import psycopg

from common.config import postgres_connection_string
from processor.warehouse import apply_schema

REPORT_FILE = Path("reports") / "quality_report.md"
SOURCES = ["usgs", "nws", "firms"]
TOPIC_FOR_SOURCE = {"usgs": "raw.earthquakes", "nws": "raw.weather_alerts", "firms": "raw.wildfires"}

# Pollers only send NEW or CHANGED items, so a short silence is normal.
# These are how long each feed can be quiet before we call it stale:
# earthquakes happen worldwide every few minutes, weather alerts change
# many times an hour, and the fire satellite delivers in bursts after each orbit.
STALE_AFTER_MINUTES = {"usgs": 15, "nws": 30, "firms": 180}

OUTCOME_COUNTS_SQL = """
    SELECT source, outcome, count(*)
    FROM quality_log
    WHERE processed_at > now() - make_interval(hours => %s)
    GROUP BY source, outcome
"""

TOP_REASONS_SQL = """
    SELECT source, outcome, reason, count(*) AS times
    FROM quality_log
    WHERE processed_at > now() - make_interval(hours => %s)
      AND outcome IN ('skipped', 'dead_letter')
    GROUP BY source, outcome, reason
    ORDER BY times DESC
    LIMIT 10
"""

LAST_DELIVERY_SQL = """
    SELECT topic, max(received_at)
    FROM raw_events
    GROUP BY topic
"""


def summarize_outcomes(rows):
    """Turn (source, outcome, count) rows into one summary per source.

    received = every message; stored = inserted + updated + unchanged
    (unchanged means a valid repeat of something already stored).
    pass rate = stored / (stored + dead_letter). Skipped messages are left out
    of the pass rate: they were valid, just not something we track (like a
    quarry blast), so they are not a quality problem.
    """
    summary = {}
    for source in SOURCES:
        summary[source] = {"received": 0, "stored": 0, "skipped": 0, "dead_letter": 0}
    for source, outcome, count in rows:
        counts = summary.setdefault(source, {"received": 0, "stored": 0, "skipped": 0, "dead_letter": 0})
        counts["received"] += count
        if outcome in ("inserted", "updated", "unchanged"):
            counts["stored"] += count
        else:
            counts[outcome] += count
    for counts in summary.values():
        checked = counts["stored"] + counts["dead_letter"]
        counts["pass_rate"] = None if checked == 0 else 100 * counts["stored"] / checked
    return summary


def describe_age(last_delivery, now):
    """'4 min ago' style text for a timestamp."""
    minutes = int((now - last_delivery).total_seconds() // 60)
    if minutes < 60:
        return f"{minutes} min ago"
    return f"{minutes // 60} h {minutes % 60} min ago"


def freshness_rows(last_deliveries, now):
    """One (source, last delivery text, status) row per source."""
    rows = []
    for source in SOURCES:
        last = last_deliveries.get(TOPIC_FOR_SOURCE[source])
        if last is None:
            rows.append((source, "never", "⚠️ no data yet"))
            continue
        minutes_quiet = (now - last).total_seconds() / 60
        if minutes_quiet > STALE_AFTER_MINUTES[source]:
            status = f"⚠️ stale (quiet more than {STALE_AFTER_MINUTES[source]} min)"
        else:
            status = "✅ fresh"
        rows.append((source, describe_age(last, now), status))
    return rows


def build_report(summary, top_reasons, freshness, hours, now):
    """Return the whole report as Markdown text."""
    lines = [
        "# Data quality report",
        "",
        f"Generated {now:%Y-%m-%d %H:%M} UTC, covering the last {hours} hours.",
        "",
        "## Messages by source",
        "",
        "| Source | Received | Stored | Skipped | Dead-lettered | Pass rate |",
        "|---|---:|---:|---:|---:|---:|",
    ]
    for source, counts in summary.items():
        rate = "n/a" if counts["pass_rate"] is None else f"{counts['pass_rate']:.1f}%"
        lines.append(
            f"| {source} | {counts['received']} | {counts['stored']} | {counts['skipped']} "
            f"| {counts['dead_letter']} | {rate} |"
        )
    lines += [
        "",
        "Pass rate = stored / (stored + dead-lettered). Skipped messages (like quarry",
        "blasts or test alerts) are valid but out of scope, so they don't count against it.",
        "",
        "## Top reasons for skipped or dead-lettered messages",
        "",
    ]
    if top_reasons:
        lines += ["| Source | Outcome | Reason | Times |", "|---|---|---|---:|"]
        for source, outcome, reason, times in top_reasons:
            lines.append(f"| {source} | {outcome} | {reason} | {times} |")
    else:
        lines.append("None. Every message was stored.")
    lines += [
        "",
        "## Feed freshness",
        "",
        "| Source | Last message | Status |",
        "|---|---|---|",
    ]
    for source, last, status in freshness:
        lines.append(f"| {source} | {last} | {status} |")
    lines.append("")
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description="Data quality report")
    parser.add_argument("--hours", type=int, default=24, help="how many hours to cover")
    hours = parser.parse_args().hours

    with psycopg.connect(postgres_connection_string()) as connection:
        apply_schema(connection)
        outcome_rows = connection.execute(OUTCOME_COUNTS_SQL, (hours,)).fetchall()
        top_reasons = connection.execute(TOP_REASONS_SQL, (hours,)).fetchall()
        last_deliveries = dict(connection.execute(LAST_DELIVERY_SQL).fetchall())

    now = datetime.now(timezone.utc)
    report = build_report(
        summarize_outcomes(outcome_rows),
        top_reasons,
        freshness_rows(last_deliveries, now),
        hours,
        now,
    )
    print(report)
    REPORT_FILE.parent.mkdir(exist_ok=True)
    REPORT_FILE.write_text(report, encoding="utf-8")
    print(f"Saved to {REPORT_FILE}")


if __name__ == "__main__":
    main()
