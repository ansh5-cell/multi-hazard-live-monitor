"""Remembers which of our events each NWS alert id belongs to.

NWS chain example:
    alert A (Alert)                         -> new event nws:A
    alert B (Update, references A)          -> same event nws:A
    alert C (Update, references B)          -> same event nws:A  (found through B)
"""

FIND_SQL = """
    SELECT event_id, first_sent
    FROM nws_alert_lineage
    WHERE alert_id = ANY(%s)
    ORDER BY first_sent
    LIMIT 1
"""

RECORD_SQL = """
    INSERT INTO nws_alert_lineage (alert_id, event_id, first_sent)
    VALUES (%s, %s, %s)
    ON CONFLICT (alert_id) DO NOTHING
"""


def find_chain(connection, referenced_alert_ids):
    """Return (event_id, first_sent) for the earliest known chain among the referenced ids.

    Returns None if we have never seen any of them (for example, the original
    alert was sent before our pipeline started).
    """
    if not referenced_alert_ids:
        return None
    row = connection.execute(FIND_SQL, (list(referenced_alert_ids),)).fetchone()
    if row is None:
        return None
    event_id, first_sent = row
    return event_id, first_sent.isoformat()


def record_alert(connection, alert_id, event_id, first_sent):
    """Remember that this alert id belongs to event_id (no-op if already recorded)."""
    connection.execute(RECORD_SQL, (alert_id, event_id, first_sent))
