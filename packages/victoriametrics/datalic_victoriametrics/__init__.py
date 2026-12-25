"""Datalic VictoriaMetrics — read-only MetricsQL over the Prometheus-compatible HTTP API."""

__version__ = "0.1.1"

from datalic_victoriametrics.connector import VictoriaMetricsConnector
from datalic_victoriametrics.read_guard import PromQLRefused, check_promql, check_request

__all__ = ["VictoriaMetricsConnector", "PromQLRefused", "check_promql", "check_request"]
