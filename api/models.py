"""The exact shape of every answer the API gives.

FastAPI uses these classes twice: to check that what we send really looks like
this, and to write the documentation page at /docs. Think of them as a promise
to whoever uses the API.
"""

from datetime import datetime

from pydantic import BaseModel


class Health(BaseModel):
    status: str
    database: str


class Event(BaseModel):
    event_id: str
    source: str
    hazard_type: str
    severity: int
    title: str
    latitude: float
    longitude: float
    region: str | None  # a state code, "Marine", or "Outside US"
    event_time: datetime
    updated_at: datetime
    ends_at: datetime | None  # only weather alerts have an end time
    status: str
    revision: int


class EventPage(BaseModel):
    count: int  # how many events are in THIS page, not in total
    events: list[Event]
    # Send this back as ?cursor=... to get the next page. Empty on the last page.
    next_cursor: str | None


class EventVersion(BaseModel):
    """One past or current version of an event, from the history table."""

    revision: int
    status: str
    severity: int
    title: str
    latitude: float
    longitude: float
    event_time: datetime
    ends_at: datetime | None
    updated_at: datetime
    recorded_at: datetime  # when WE stored this version


class EventDetail(Event):
    history: list[EventVersion]  # oldest version first


class Cluster(BaseModel):
    cluster_id: int
    region: str | None
    center_latitude: float
    center_longitude: float
    event_count: int
    hazard_types: list[str]
    max_severity: int
    first_event_time: datetime
    last_event_time: datetime
    closes_at: datetime  # the cluster can still grow until this time


class ClusterList(BaseModel):
    count: int
    clusters: list[Cluster]


class RegionActivity(BaseModel):
    region: str
    hazard_type: str
    events_1h: int
    events_6h: int
    events_24h: int


class RegionActivityList(BaseModel):
    count: int
    regions: list[RegionActivity]
