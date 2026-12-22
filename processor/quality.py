"""The data contract: rules every normalized event must pass before it is stored.

Written with pandera ("pandas with rules"). Each rule has a plain-English
error message, and validation is "lazy": it collects EVERY broken rule
instead of stopping at the first one, so a dead-letter reason can list them all.
"""

from datetime import datetime, timedelta, timezone

import pandas as pd
import pandera.pandas as pa

from processor.regions import MARINE, OUTSIDE_US

SOURCES = ["usgs", "nws", "firms"]
HAZARD_TYPES = ["earthquake", "weather_alert", "wildfire"]
STATUSES = ["active", "updated", "cancelled"]

# The 56 codes in the Census state file (50 states, DC, and 5 territories)
STATE_CODES = [
    "AK", "AL", "AR", "AS", "AZ", "CA", "CO", "CT", "DC", "DE", "FL", "GA", "GU", "HI",
    "IA", "ID", "IL", "IN", "KS", "KY", "LA", "MA", "MD", "ME", "MI", "MN", "MO", "MP",
    "MS", "MT", "NC", "ND", "NE", "NH", "NJ", "NM", "NV", "NY", "OH", "OK", "OR", "PA",
    "PR", "RI", "SC", "SD", "TN", "TX", "UT", "VA", "VI", "VT", "WA", "WI", "WV", "WY",
]
REGIONS = STATE_CODES + [MARINE, OUTSIDE_US]

EARLIEST_ALLOWED = datetime(2000, 1, 1, tzinfo=timezone.utc)
# Clocks on different servers disagree a little; allow events up to 1 hour "ahead"
FUTURE_TOLERANCE = timedelta(hours=1)

# Columns we check (raw_payload is kept as-is and not validated)
CHECKED_FIELDS = [
    "event_id", "source", "hazard_type", "severity", "title", "latitude", "longitude",
    "event_time", "updated_at", "ingested_at", "ends_at", "status", "region",
]


# --- small helpers used by the timestamp rules ---------------------------------


def parse_timestamp(value):
    """Return a datetime for an ISO timestamp string, or None if it is not one."""
    if not isinstance(value, str):
        return None
    try:
        return datetime.fromisoformat(value)
    except ValueError:
        return None


def has_timezone(value):
    """True for an ISO timestamp that says which timezone it is in."""
    moment = parse_timestamp(value)
    return moment is not None and moment.tzinfo is not None


def is_after_2000(value):
    moment = parse_timestamp(value)
    if moment is None or moment.tzinfo is None:
        return True  # has_timezone already reports this problem
    return moment >= EARLIEST_ALLOWED


def is_not_in_the_future(value):
    moment = parse_timestamp(value)
    if moment is None or moment.tzinfo is None:
        return True  # has_timezone already reports this problem
    return moment <= datetime.now(timezone.utc) + FUTURE_TOLERANCE


def not_before(row, later_field, earlier_field):
    """Row rule: row[later_field] must not be earlier than row[earlier_field].

    Passes when either value is missing or unreadable; other rules report those.
    """
    later = parse_timestamp(row[later_field])
    earlier = parse_timestamp(row[earlier_field])
    if later is None or earlier is None or later.tzinfo is None or earlier.tzinfo is None:
        return True
    return later >= earlier


def timestamp_column(nullable=False, may_be_in_future=False):
    """The rules timestamp fields share.

    ends_at sets may_be_in_future: a warning issued now can end tomorrow,
    but nothing can HAPPEN, be updated, or be received in the future.
    """
    checks = [
        pa.Check(has_timezone, element_wise=True, error="must be an ISO timestamp with a timezone"),
        pa.Check(is_after_2000, element_wise=True, error="must be after the year 2000"),
    ]
    if not may_be_in_future:
        checks.append(
            pa.Check(is_not_in_the_future, element_wise=True, error="must not be more than 1 hour in the future")
        )
    return pa.Column(
        None,  # no type check here: the rules above parse the text themselves
        nullable=nullable,
        checks=checks,
    )


EVENT_SCHEMA = pa.DataFrameSchema(
    columns={
        "event_id": pa.Column(str, pa.Check.str_length(min_value=1, error="must not be empty")),
        "source": pa.Column(str, pa.Check.isin(SOURCES, error=f"must be one of {SOURCES}")),
        "hazard_type": pa.Column(str, pa.Check.isin(HAZARD_TYPES, error=f"must be one of {HAZARD_TYPES}")),
        # int (not float): 2.5 is not a valid severity
        "severity": pa.Column(int, pa.Check.in_range(1, 5, error="must be between 1 and 5")),
        "title": pa.Column(str, pa.Check.str_length(min_value=1, error="must not be empty")),
        # coerce=True turns a whole number like 40 into 40.0; text like "north" fails
        "latitude": pa.Column(float, pa.Check.in_range(-90, 90, error="must be between -90 and 90"), coerce=True),
        "longitude": pa.Column(float, pa.Check.in_range(-180, 180, error="must be between -180 and 180"), coerce=True),
        "event_time": timestamp_column(),
        "updated_at": timestamp_column(),
        "ingested_at": timestamp_column(),
        "ends_at": timestamp_column(nullable=True, may_be_in_future=True),
        "status": pa.Column(str, pa.Check.isin(STATUSES, error=f"must be one of {STATUSES}")),
        "region": pa.Column(str, pa.Check.isin(REGIONS, error="must be a state code, Marine, or Outside US")),
    },
    # Rules that compare two fields of the same event
    checks=[
        pa.Check(
            lambda frame: frame.apply(not_before, axis=1, args=("updated_at", "event_time")),
            error="updated_at must not be earlier than event_time",
        ),
        pa.Check(
            lambda frame: frame.apply(not_before, axis=1, args=("ends_at", "event_time")),
            error="ends_at must not be earlier than event_time",
        ),
    ],
    strict=False,
)


def describe_failure(column, check):
    """Turn one pandera failure about a single field into a short readable phrase."""
    check = str(check)
    # pandera's built-in checks have technical names; translate the common ones
    if check == "not_nullable":
        return f"{column} is missing"
    if check.startswith("coerce_dtype"):
        return f"{column} is not a number"
    if check.startswith("dtype("):
        expected = check[len("dtype('"):-2]
        return f"{column} has the wrong type (expected {expected})"
    return f"{column} {check}"


def validate_event(event):
    """Check one normalized event. Returns a list of problems (empty list = valid)."""
    frame = pd.DataFrame([{field: event.get(field) for field in CHECKED_FIELDS}])
    try:
        EVENT_SCHEMA.validate(frame, lazy=True)
    except pa.errors.SchemaErrors as errors:
        problems = []
        fields_already_reported = set()
        for failure in errors.failure_cases.itertuples():
            if failure.schema_context == "DataFrameSchema":
                # A rule comparing two fields: its message already says everything
                phrase = str(failure.check)
            elif failure.column in fields_already_reported:
                # One problem per field is enough ("latitude is not a number"
                # makes "latitude out of range" redundant)
                continue
            else:
                fields_already_reported.add(failure.column)
                phrase = describe_failure(failure.column, failure.check)
            if phrase not in problems:
                problems.append(phrase)
        return problems
    return []


RECORD_OUTCOME_SQL = """
    INSERT INTO quality_log (topic, "partition", "offset", source, outcome, reason)
    VALUES (%s, %s, %s, %s, %s, %s)
    ON CONFLICT (topic, "partition", "offset") DO NOTHING
"""


def record_outcome(connection, topic, partition, offset, source, outcome, reason=None):
    """Log what happened to one Kafka message. A replayed message is not counted twice."""
    connection.execute(RECORD_OUTCOME_SQL, (topic, partition, offset, source, outcome, reason))
