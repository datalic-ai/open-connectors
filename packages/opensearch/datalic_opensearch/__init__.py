"""
Datalic OpenSearch — search, aggregations, and cluster management.

Supports self-hosted OpenSearch and AWS managed OpenSearch/Serverless.
"""

__version__ = "0.1.0"

from datalic_opensearch.connector import OpenSearchConnector
from datalic_opensearch.capabilities import CAPABILITIES

__all__ = ["OpenSearchConnector", "CAPABILITIES"]
