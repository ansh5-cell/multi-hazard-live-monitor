"""The REST API: lets other programs ask for hazard data by URL and get JSON.

It only reads from Postgres. It never touches Kafka, so a bug or a crash here
cannot stop events from being collected.

Run from the project root:  uvicorn api.main:app --port 8000
Then open http://localhost:8000/docs to try every endpoint in the browser.
"""

import time
from contextlib import asynccontextmanager
from typing import Annotated, Literal

import psycopg
from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from prometheus_client import Counter, Histogram

from api import queries
from api.cursor import decode_cursor, encode_cursor
from api.database import make_pool
from api.models import ClusterList, EventDetail, EventPage, Health, RegionActivityList
from common.hazards import REGIONS
from common.metrics import start_metrics_server

REQUESTS = Counter("hazard_api_requests_total", "Requests answered", ["endpoint", "status"])
REQUEST_SECONDS = Histogram(
    "hazard_api_request_seconds",
    "Seconds to answer a request",
    ["endpoint"],
    buckets=[0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10],
)


@asynccontextmanager
async def lifespan(app):
    """Runs once around the whole life of the API: open the pool, serve, close it."""
    # On its own port, which Docker does not open to the outside
    start_metrics_server()
    app.state.pool = make_pool()
    # Does not wait for Postgres, so the API can start even while it is down
    app.state.pool.open()
    yield
    app.state.pool.close()


app = FastAPI(
    title="Multi-Hazard Live Monitor API",
    description="Live earthquakes, weather alerts, and wildfires for North America. Read-only.",
    version="1.0.0",
    lifespan=lifespan,
)


@app.middleware("http")
async def measure_request(request, call_next):
    """Runs around every request to count and time it."""
    started = time.perf_counter()
    status = 500  # what the visitor gets if our code crashes below
    try:
        response = await call_next(request)
        status = response.status_code
        return response
    finally:
        # Use the pattern "/events/{event_id}", not the real address. Every
        # different label value is stored separately, so one per event id would
        # flood Prometheus. Addresses that do not exist share one label.
        route = request.scope.get("route")
        endpoint = route.path if route is not None else "unknown"
        REQUESTS.labels(endpoint, str(status)).inc()
        REQUEST_SECONDS.labels(endpoint).observe(time.perf_counter() - started)


@app.exception_handler(psycopg.OperationalError)
def database_unavailable(request, error):
    """Postgres is down or too slow: answer 503 ("try again later").

    The details go to the log only, because they can contain host and user names.
    """
    print(f"{request.url.path}: database problem: {error}")
    return JSONResponse(status_code=503, content={"detail": "The database is not available right now."})


@app.exception_handler(psycopg.DataError)
def unusable_value(request, error):
    """Postgres refused a value from the URL (for example a hidden zero byte in an id)."""
    return JSONResponse(status_code=422, content={"detail": "A value in the request is not valid."})


# --- shared pieces that endpoints ask for with Depends() -----------------------


def get_connection(request: Request):
    """Borrow a connection for one request and give it back afterwards."""
    with request.app.state.pool.connection() as connection:
        yield connection


def check_state(
    state: Annotated[
        str | None,
        Query(description="Two-letter state code such as CA, or Marine, or Outside US"),
    ] = None,
):
    """Accept any capitalization, and refuse unknown states.

    Without this check, a typo would return an empty list, which looks like
    "nothing is happening there".
    """
    if state is None:
        return None
    for region in REGIONS:
        if region.lower() == state.strip().lower():
            return region
    raise HTTPException(status_code=422, detail=f"Unknown state '{state}'. Use a code like CA, or Marine, or Outside US.")


Connection = Annotated[psycopg.Connection, Depends(get_connection)]
State = Annotated[str | None, Depends(check_state)]


# --- the endpoints -------------------------------------------------------------


@app.get("/health", response_model=Health, tags=["system"])
def health(connection: Connection):
    """Is the API up, and can it reach the database? 503 means the database is down."""
    connection.execute("SELECT 1")
    return {"status": "ok", "database": "ok"}


@app.get("/events", response_model=EventPage, tags=["events"])
def list_events(
    connection: Connection,
    state: State,
    hazard_type: Literal["earthquake", "weather_alert", "wildfire"] | None = None,
    min_severity: Annotated[int, Query(ge=1, le=5, description="1 (minor) to 5 (extreme)")] = 1,
    hours: Annotated[int, Query(ge=1, le=168, description="How far back to look, up to 7 days")] = 24,
    limit: Annotated[int, Query(ge=1, le=500, description="Events per page")] = 100,
    cursor: Annotated[str | None, Query(description="next_cursor from the previous page")] = None,
):
    """Current events, newest first. Cancelled events are left out."""
    after = None
    if cursor is not None:
        try:
            after = decode_cursor(cursor)
        except ValueError:
            raise HTTPException(status_code=422, detail="Invalid cursor. Use next_cursor from the previous page.")

    # Ask for one more than we need: if it comes back, there is a next page
    events = queries.load_events(
        connection,
        hours=hours,
        min_severity=min_severity,
        limit=limit + 1,
        hazard_type=hazard_type,
        state=state,
        after=after,
    )
    next_cursor = None
    if len(events) > limit:
        events = events[:limit]
        next_cursor = encode_cursor(events[-1]["event_time"], events[-1]["event_id"])
    return {"count": len(events), "events": events, "next_cursor": next_cursor}


@app.get("/events/{event_id}", response_model=EventDetail, tags=["events"])
def get_event(event_id: str, connection: Connection):
    """One event (cancelled ones too) with every version we have seen of it."""
    event = queries.load_event(connection, event_id)
    if event is None:
        raise HTTPException(status_code=404, detail=f"No event with id '{event_id}'.")
    event["history"] = queries.load_event_history(connection, event_id)
    return event


@app.get("/clusters/active", response_model=ClusterList, tags=["clusters"])
def list_active_clusters(connection: Connection):
    """Places where several hazard types are happening close together right now."""
    clusters = queries.load_active_clusters(connection)
    return {"count": len(clusters), "clusters": clusters}


@app.get("/regions/activity", response_model=RegionActivityList, tags=["regions"])
def list_region_activity(connection: Connection, state: State):
    """How many events each region had in the last 1, 6 and 24 hours."""
    regions = queries.load_region_activity(connection, state=state)
    return {"count": len(regions), "regions": regions}
