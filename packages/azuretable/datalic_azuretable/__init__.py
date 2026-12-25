"""Datalic Azure Table — read-only entity reads over Azure Table Storage."""

__version__ = "0.1.1"

from datalic_azuretable.authoring import AUTHORING_GUIDANCE
from datalic_azuretable.connector import AzureTableConnector
from datalic_azuretable.read_guard import AzureTableWriteRefused, check_filter, validate_read

__all__ = ["AUTHORING_GUIDANCE", "AzureTableConnector", "AzureTableWriteRefused", "check_filter", "validate_read"]
