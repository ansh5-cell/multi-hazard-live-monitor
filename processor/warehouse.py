"""All Postgres writes for the processor.

The key idea is the UPSERT: "insert this event, or if we already have it,
update it, but only if this version is newer than what we stored".
"""

from pathlib import Path

from psycopg.types.json import Jsonb

SCHEMA_FOLDER = Path(__file__).resolve().parent.parent / "db" / "init"


def apply_schema(connection):
    """Run every SQL file in db/init, in name order.

    Postgres only runs db/init by itself the very first time the database is
    created. Running the files at startup too means new tables from later
    phases appear without wiping data. It is safe because every statement
    uses IF NOT EXISTS.
    """
    for sql_file in sorted(SCHEMA_FOLDER.glob("*.sql")):
        connection.execute(sql_file.read_text())
    connection.commit()


SAVE_RAW_SQL = """
    INSERT INTO raw_events (topic, kafka_partition, kafka_offset, source, source_event_id, payload)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (topic, kafka_partition, kafka_offset) DO NOTHING
"""


def save_raw_event(connection, topic, partition, offset, raw_message):
    """Store the raw message in the bronze table (skipped if we stored it before)."""
    payload = raw_message.get("payload") or {}
    source_event_id = payload.get("id") if isinstance(payload, dict) else None
    connection.execute(
        SAVE_RAW_SQL,
        (topic, partition, offset, raw_message.get("source"), source_event_id, Jsonb(raw_message)),
    )


# How the upsert decides what to do:
# - New event_id: INSERT, status stays 'active', revision 1.
# - Known event_id AND this version is newer (updated_at is later): UPDATE,
#   status becomes 'updated' (or 'cancelled'), revision goes up by one.
# - Known event_id and NOT newer: the WHERE clause blocks the update. That
#   covers exact duplicates AND old versions arriving late (out of order),
#   so an old revision can never overwrite a newer one.
# ingested_at is deliberately missing from the UPDATE list: it keeps the time
# we FIRST saw the event.
UPSERT_SQL = """
    INSERT INTO hazard_events (
        event_id, source, hazard_type, severity, title, latitude, longitude,
        event_time, updated_at, ingested_at, ends_at, status, region, raw_payload
    )
    VALUES (
        %(event_id)s, %(source)s, %(hazard_type)s, %(severity)s, %(title)s,
        %(latitude)s, %(longitude)s, %(event_time)s, %(updated_at)s,
        %(ingested_at)s, %(ends_at)s, %(status)s, %(region)s, %(raw_payload)s
    )
    ON CONFLICT (event_id) DO UPDATE SET
        severity        = EXCLUDED.severity,
        title           = EXCLUDED.title,
        latitude        = EXCLUDED.latitude,
        longitude       = EXCLUDED.longitude,
        event_time      = EXCLUDED.event_time,
        updated_at      = EXCLUDED.updated_at,
        ends_at         = EXCLUDED.ends_at,
        region          = EXCLUDED.region,
        raw_payload     = EXCLUDED.raw_payload,
        status          = CASE WHEN EXCLUDED.status = 'cancelled' THEN 'cancelled'
                               ELSE 'updated' END,
        revision        = hazard_events.revision + 1,
        last_written_at = now()
    WHERE EXCLUDED.updated_at > hazard_events.updated_at
    RETURNING revision, status
"""

SAVE_HISTORY_SQL = """
    INSERT INTO hazard_event_history (
        event_id, revision, severity, title, latitude, longitude,
        event_time, updated_at, ends_at, status, raw_payload
    )
    VALUES (
        %(event_id)s, %(revision)s, %(severity)s, %(title)s, %(latitude)s,
        %(longitude)s, %(event_time)s, %(updated_at)s, %(ends_at)s, %(status)s,
        %(raw_payload)s
    )
    ON CONFLICT (event_id, updated_at) DO NOTHING
"""


def upsert_hazard_event(connection, event):
    """Insert or update one normalized event. Returns "inserted", "updated", or "unchanged".

    Does NOT commit: the caller commits once everything for this message is done,
    so the raw row, the current row, and the history row are saved all together
    or not at all (one transaction).
    """
    parameters = dict(event)
    # psycopg needs to be told that a dictionary should be stored as JSONB
    parameters["raw_payload"] = Jsonb(event["raw_payload"])

    row = connection.execute(UPSERT_SQL, parameters).fetchone()
    if row is None:
        # The WHERE clause blocked the update: duplicate or older version.
        return "unchanged"

    revision, status = row
    history_parameters = dict(parameters)
    history_parameters["revision"] = revision
    history_parameters["status"] = status
    connection.execute(SAVE_HISTORY_SQL, history_parameters)

    if revision == 1:
        return "inserted"
    return "updated"
