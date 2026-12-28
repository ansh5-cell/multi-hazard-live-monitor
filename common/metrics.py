"""Lets a service report numbers about itself ("metrics") for Prometheus to collect.

Each service keeps its numbers in memory and shows them on a tiny web page at
/metrics. Prometheus visits every page every 15 seconds and stores what it reads.

The three kinds of metric used in this project:
  Counter    only goes up, e.g. messages processed. Prometheus turns it into a
             rate ("12 per second") and copes with it restarting from 0.
  Gauge      a value that can go up and down, e.g. the time of the last success.
  Histogram  counts how many measurements fell under each time limit, which
             shows both the typical speed and the slow cases.
"""

from prometheus_client import Gauge, start_http_server

from common.config import METRICS_PORT

# Used by every service that repeats a task on a timer (the pollers,
# region-counts, star-loader). A service can be running and still achieve
# nothing, so we record when it last actually WORKED. It is a time in seconds
# since 1970, so "how long ago" in Prometheus is: time() - this value.
LAST_SUCCESS = Gauge(
    "hazard_last_success_timestamp_seconds",
    "When this repeating task last finished successfully",
    ["task"],
)


def start_metrics_server():
    """Show this service's metrics at http://<service>:9100/metrics, in the background."""
    try:
        start_http_server(METRICS_PORT)
    except OSError as error:
        # For example the port is taken. Losing the metrics is bad, but losing
        # the pipeline because of its metrics would be much worse.
        print(f"warning: no metrics, could not use port {METRICS_PORT}: {error}")
