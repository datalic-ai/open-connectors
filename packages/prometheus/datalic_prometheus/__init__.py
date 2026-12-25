"""Datalic Prometheus — read-only PromQL over the Prometheus HTTP API."""

__version__ = "0.1.1"

from datalic_prometheus.connector import PrometheusConnector
from datalic_prometheus.read_guard import PromQLRefused, check_promql, check_request

__all__ = ["PrometheusConnector", "PromQLRefused", "check_promql", "check_request"]
