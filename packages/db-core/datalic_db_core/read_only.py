"""What every connector raises when a statement would change data."""

from __future__ import annotations

from datalic_db_core.sql_keywords import is_destructive_sql

__all__ = ["READ_ONLY_ERROR_MSG", "ReadOnlyViolationError", "is_destructive_sql"]

READ_ONLY_ERROR_MSG = "This connector only reads. The statement would change data, so it was not sent to the database."


class ReadOnlyViolationError(PermissionError):
    """Raised before anything reaches the database."""

    def __init__(self, message: str | None = None) -> None:
        super().__init__(message or READ_ONLY_ERROR_MSG)
