"""Datalic object storage — read-only DuckDB SQL over files in buckets.

Connection keys: ``objectstore`` (with a ``provider`` option), and the
fixed-provider keys ``s3`` (also MinIO / R2 / any S3-compatible store via
``endpoint``), ``gcs`` and ``azureblob``.
"""

__version__ = "0.1.0"

from datalic_objectstore.capabilities import CAPABILITIES
from datalic_objectstore.connector import (
    AzureBlobConnector,
    GCSConnector,
    ObjectStoreConnector,
    S3Connector,
)

__all__ = [
    "CAPABILITIES",
    "AzureBlobConnector",
    "GCSConnector",
    "ObjectStoreConnector",
    "S3Connector",
]
