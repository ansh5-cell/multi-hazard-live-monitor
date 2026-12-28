"""Page bookmarks ("cursors") for long lists.

Events are listed newest first. A cursor remembers the last event of a page, so
the next page means "everything older than this one".

Why not page numbers? New events arrive all the time at the top of the list.
With page numbers, everything shifts down while you read, and page 2 would
repeat events you already saw on page 1. A bookmark does not move.
"""

import base64
from datetime import datetime


def encode_cursor(event_time, event_id):
    """Pack the last event's time and id into one text that is safe inside a URL."""
    text = f"{event_time.isoformat()}|{event_id}"
    return base64.urlsafe_b64encode(text.encode()).decode()


def decode_cursor(cursor):
    """Undo encode_cursor. Raises ValueError if the text is not one of our cursors."""
    # Bad base64 and bad UTF-8 both raise kinds of ValueError already
    text = base64.urlsafe_b64decode(cursor.encode()).decode()
    time_text, separator, event_id = text.partition("|")
    event_time = datetime.fromisoformat(time_text)
    if not separator or not event_id or event_time.tzinfo is None:
        raise ValueError("not a cursor made by this API")
    return event_time, event_id
