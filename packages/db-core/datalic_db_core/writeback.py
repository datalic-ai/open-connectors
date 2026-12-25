"""What every connector's write-back takes and returns: the target, the result and the backup it can be undone with."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Any

__all__ = ["BackupRef", "WriteNotSupportedError", "WriteResult", "WriteTargetSpec"]


@dataclass(frozen=True)
class WriteTargetSpec:
    schema: str | None = None
    table: str | None = None
    columns: tuple[tuple[str, str], ...] = ()
    options: dict[str, Any] | None = None


@dataclass(frozen=True)
class BackupRef:
    backend: str
    identifier: str
    original: str
    created_at: datetime
    extra: dict[str, Any] | None = None


@dataclass(frozen=True)
class WriteResult:
    run_id: str
    mode: str
    rows_written: int
    duration_ms: int
    destination: str
    backup: BackupRef | None = None


class WriteNotSupportedError(NotImplementedError):
    pass
