"""Datalic Apache Solr — read-only search, JSON facets and dense-vector kNN."""

__version__ = "0.1.1"

from datalic_solr.capabilities import CAPABILITIES
from datalic_solr.connector import SolrConnector

__all__ = ["SolrConnector", "CAPABILITIES"]
