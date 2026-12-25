"""Datalic InfluxDB — Flux query language connector with bucket management."""
__version__ = "0.1.0"
from datalic_influxdb.connector import InfluxDBConnector
from datalic_influxdb.capabilities import CAPABILITIES
__all__ = ["InfluxDBConnector", "CAPABILITIES"]
