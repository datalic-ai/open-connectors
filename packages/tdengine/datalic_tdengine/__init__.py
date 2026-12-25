"""Datalic TDengine — read-only TDengine SQL over the REST interface."""

__version__ = "0.1.0"

from datalic_tdengine.connector import TDengineConnector
from datalic_tdengine.read_guard import TDengineWriteRefused, assert_read_only

__all__ = ["TDengineConnector", "TDengineWriteRefused", "assert_read_only"]
