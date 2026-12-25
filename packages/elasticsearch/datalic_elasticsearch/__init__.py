"""
Datalic Elasticsearch — search, aggregations, and cluster management.


"""

__version__ = "0.1.0"

from datalic_elasticsearch.connector import ElasticsearchConnector
from datalic_elasticsearch.capabilities import CAPABILITIES

__all__ = ["ElasticsearchConnector", "CAPABILITIES"]
