"""Datalic Milvus — vector similarity search and scalar reads over Milvus
collections (self-hosted Milvus and Zilliz Cloud via URI + token)."""

__version__ = "0.1.1"

from datalic_milvus.connector import MilvusConnector
from datalic_milvus.capabilities import CAPABILITIES

__all__ = ["MilvusConnector", "CAPABILITIES"]
