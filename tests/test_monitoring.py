"""Checks that the alert rules and the Grafana page ask for metrics that exist.

If someone renames a metric in the code, a chart or an alert that still uses the
old name does not fail: it just stays empty and quiet forever. These tests make
that mistake loud. (When each alert fires is tested in monitoring/alerts_test.yml.)
"""

import json
import re
from pathlib import Path

from prometheus_client import REGISTRY

# Importing these registers every metric the services report
import api.main  # noqa: F401
import processor.cluster_detector  # noqa: F401
import processor.main  # noqa: F401
import producers.polling  # noqa: F401

MONITORING = Path(__file__).resolve().parent.parent / "monitoring"
DASHBOARD = json.loads((MONITORING / "grafana/dashboards/pipeline_health.json").read_text())


def names_the_services_report():
    names = set()
    for metric in REGISTRY.collect():
        names.add(metric.name)
        # Counters and histograms are read under names with these endings
        names.update(metric.name + ending for ending in ("_total", "_bucket", "_sum", "_count"))
    return names


def our_metrics_in(text):
    return set(re.findall(r"\bhazard_\w+", text))


def test_alerts_use_metrics_that_exist():
    used = our_metrics_in((MONITORING / "alerts.yml").read_text())
    assert used and used <= names_the_services_report()


def test_charts_use_metrics_that_exist():
    used = set()
    for panel in DASHBOARD["panels"]:
        for target in panel["targets"]:
            used |= our_metrics_in(target["expr"])
    assert used and used <= names_the_services_report()


def test_every_chart_explains_itself():
    for panel in DASHBOARD["panels"]:
        assert panel["description"], panel["title"]


def test_every_service_with_metrics_is_collected():
    """A new service that reports metrics must be added to prometheus.yml too."""
    targets = set(re.findall(r"- ([\w-]+):9100", (MONITORING / "prometheus.yml").read_text()))
    assert targets == {
        "usgs-poller", "nws-poller", "firms-poller", "processor",
        "cluster-detector", "region-counts", "star-loader", "api",
    }
