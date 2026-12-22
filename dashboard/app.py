"""The Multi-Hazard Live Monitor dashboard.

Run it with Docker (it starts with everything else):  http://localhost:8501
Or on your Mac:  streamlit run dashboard/app.py

How Streamlit works: this whole file runs top to bottom every time you click
something. Queries are cached for 60 seconds so clicking around stays fast,
and the pages refresh themselves every 60 seconds.
"""

import sys
from datetime import datetime, timezone
from pathlib import Path

# "streamlit run dashboard/app.py" only puts the dashboard/ folder on Python's
# path. Adding the project root lets us import common/ and processor/ too.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pydeck as pdk  # noqa: E402
import streamlit as st  # noqa: E402

from common.config import CLUSTER_RADIUS_KM  # noqa: E402
from dashboard import queries  # noqa: E402
from dashboard.styling import HAZARD_LABELS, color_for, describe_age, prepare_map_points  # noqa: E402
from processor.quality_report import (  # noqa: E402
    LAST_DELIVERY_SQL,
    OUTCOME_COUNTS_SQL,
    TOP_REASONS_SQL,
    freshness_rows,
    summarize_outcomes,
)

REFRESH_SECONDS = 60
US_VIEW = pdk.ViewState(latitude=39.0, longitude=-98.0, zoom=3.2)

st.set_page_config(page_title="Multi-Hazard Live Monitor", page_icon="🌎", layout="wide")


# --- cached data loading (each result is reused for 60 seconds) ------------------


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_events(window_hours, hazard_types, min_severity, region):
    return queries.load_events(window_hours, hazard_types, min_severity, region)


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_regions():
    return queries.load_regions()


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_clusters(include_closed):
    return queries.load_clusters(include_closed)


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_cluster_members(cluster_id):
    return queries.load_cluster_members(cluster_id)


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_region_activity():
    return queries.load_region_activity()


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_history():
    return queries.load_activity_history()


@st.cache_data(ttl=REFRESH_SECONDS)
def cached_quality():
    outcomes = queries.run_query(OUTCOME_COUNTS_SQL, (24,))
    reasons = queries.run_query(TOP_REASONS_SQL, (24,))
    deliveries = queries.run_query(LAST_DELIVERY_SQL)
    return outcomes, reasons, deliveries


# --- sidebar filters --------------------------------------------------------------

st.sidebar.title("🌎 Filters")
window_label = st.sidebar.radio("Time window", list(queries.TIME_WINDOWS), index=2)
window_hours = queries.TIME_WINDOWS[window_label]
hazard_types = st.sidebar.multiselect(
    "Hazard types",
    queries.ALL_HAZARD_TYPES,
    default=queries.ALL_HAZARD_TYPES,
    format_func=lambda kind: HAZARD_LABELS[kind],
)
min_severity = st.sidebar.slider("Minimum severity", min_value=1, max_value=5, value=1)
region_choice = st.sidebar.selectbox("Region", ["All regions"] + cached_regions())
region = None if region_choice == "All regions" else region_choice
st.sidebar.caption(
    "Severity: 1 minor … 5 extreme. Earthquakes by magnitude, fires by radiative power, "
    "weather alerts by the NWS rating."
)
st.sidebar.caption(f"Updates every {REFRESH_SECONDS} seconds.")

st.title("Multi-Hazard Live Monitor")
st.caption("Live USGS earthquakes, NWS weather alerts, and NASA FIRMS wildfire detections")

map_tab, cluster_tab, trend_tab, quality_tab = st.tabs(
    ["🗺️ Live map", "⚠️ Cluster alerts", "📈 Trends", "✅ Data quality"]
)


# --- page 1: live map --------------------------------------------------------------


@st.fragment(run_every=REFRESH_SECONDS)
def live_map():
    events = cached_events(window_hours, tuple(hazard_types), min_severity, region)
    open_clusters = cached_clusters(False)

    columns = st.columns(5)
    for column, kind in zip(columns, queries.ALL_HAZARD_TYPES):
        count = int((events["hazard_type"] == kind).sum()) if not events.empty else 0
        column.metric(HAZARD_LABELS[kind], f"{count:,}")
    columns[3].metric("⚠️ Open clusters", len(open_clusters))
    if events.empty:
        columns[4].metric("Newest event", "none")
        st.info("No events match these filters. Try a longer time window or a lower severity.")
        return
    columns[4].metric("Newest event", describe_age(events["event_time"].max()))

    points = prepare_map_points(events)
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=points,
        get_position=["longitude", "latitude"],
        get_fill_color="color",
        get_radius="radius",          # meters, so dots grow when you zoom in...
        radius_min_pixels=3,          # ...but never shrink below 3 pixels
        radius_max_pixels=18,         # ...or grow past 18
        pickable=True,
        stroked=True,
        get_line_color=[255, 255, 255, 120],
        line_width_min_pixels=0.5,
    )
    tooltip = {"html": "<b>{title}</b><br/>{kind} · severity {severity}<br/>{when} · {region}"}
    st.pydeck_chart(pdk.Deck(layers=[layer], initial_view_state=US_VIEW, tooltip=tooltip), height=560)
    st.caption(
        f"Showing {len(points):,} events. Weather alerts are drawn at the center of their area. "
        f"Hover over a dot for details."
    )


# --- page 2: cluster alerts ---------------------------------------------------------


@st.fragment(run_every=REFRESH_SECONDS)
def cluster_alerts():
    st.subheader("Multi-hazard clusters")
    st.write(
        f"A cluster is 3 or more events of at least 2 different hazard types within "
        f"{CLUSTER_RADIUS_KM:g} km and a few hours of each other."
    )
    include_closed = st.toggle("Include closed clusters", value=False)
    clusters = cached_clusters(include_closed)
    if clusters.empty:
        st.info("No clusters right now. That is normal on a quiet day.")
        return

    rings = clusters.copy()
    rings["color"] = rings["max_severity"].map(lambda level: [230, 120, 0, 60 + 35 * level])
    rings["label"] = rings.apply(
        lambda row: f"Cluster #{row.cluster_id}: {row.event_count} events ({', '.join(row.hazard_types)})",
        axis=1,
    )
    rings = rings[["center_latitude", "center_longitude", "color", "label"]]
    layer = pdk.Layer(
        "ScatterplotLayer",
        data=rings,
        get_position=["center_longitude", "center_latitude"],
        get_fill_color="color",
        get_radius=CLUSTER_RADIUS_KM * 1000,  # meters: the real cluster radius
        radius_min_pixels=8,  # still visible when zoomed out to the whole country
        pickable=True,
        stroked=True,
        get_line_color=[230, 120, 0, 255],
        line_width_min_pixels=2,
    )
    st.pydeck_chart(
        pdk.Deck(layers=[layer], initial_view_state=US_VIEW, tooltip={"text": "{label}"}), height=420
    )

    table = clusters[
        ["cluster_id", "status", "region", "event_count", "hazard_types", "max_severity",
         "first_event_time", "last_event_time"]
    ]
    st.dataframe(table, hide_index=True, width="stretch")

    chosen = st.selectbox("See the events in cluster", clusters["cluster_id"].tolist())
    st.dataframe(cached_cluster_members(chosen), hide_index=True, width="stretch")


# --- page 3: trends ------------------------------------------------------------------


@st.fragment(run_every=REFRESH_SECONDS)
def trends():
    st.subheader("Events in the past hour, over the last 24 hours")
    history = cached_history()
    if history.empty:
        st.info("No snapshots yet. The region-counts service saves one every minute.")
    else:
        colors = ["#" + "".join(f"{part:02x}" for part in color_for(kind)[:3]) for kind in history.columns]
        st.line_chart(history, color=colors)

    st.subheader("Most active regions (rolling windows)")
    activity = cached_region_activity()
    activity = activity.rename(
        columns={"events_1h": "last 1h", "events_6h": "last 6h", "events_24h": "last 24h"}
    )
    st.dataframe(activity, hide_index=True, width="stretch")


# --- page 4: data quality --------------------------------------------------------------


@st.fragment(run_every=REFRESH_SECONDS)
def data_quality():
    outcomes, reasons, deliveries = cached_quality()
    summary = summarize_outcomes(outcomes.itertuples(index=False, name=None))
    now = datetime.now(timezone.utc)
    last_deliveries = dict(deliveries.itertuples(index=False, name=None))
    freshness = {source: (last, status) for source, last, status in freshness_rows(last_deliveries, now)}

    st.subheader("Last 24 hours, per source")
    columns = st.columns(3)
    for column, (source, counts) in zip(columns, summary.items()):
        rate = "n/a" if counts["pass_rate"] is None else f"{counts['pass_rate']:.1f}%"
        column.metric(f"{source.upper()} pass rate", rate)
        column.write(
            f"{counts['received']:,} received · {counts['stored']:,} stored · "
            f"{counts['skipped']:,} skipped · {counts['dead_letter']:,} dead-lettered"
        )
        last, status = freshness[source]
        column.write(f"Last message {last}: {status}")

    st.subheader("Why messages were skipped or dead-lettered")
    if reasons.empty:
        st.success("Every message in the last 24 hours was stored.")
    else:
        st.dataframe(reasons, hide_index=True, width="stretch")
    st.caption(
        "Pass rate = stored / (stored + dead-lettered). Skipped messages (quarry blasts, test "
        "alerts, low-confidence fire pixels) are valid but out of scope."
    )


with map_tab:
    live_map()
with cluster_tab:
    cluster_alerts()
with trend_tab:
    trends()
with quality_tab:
    data_quality()
