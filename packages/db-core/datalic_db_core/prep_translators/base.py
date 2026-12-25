"""Base classes and shared types for prep translators."""

from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class PrepOp:
    """One cleaning operation, backend-agnostic."""

    op: str
    columns: list[str] = field(default_factory=list)
    params: dict[str, Any] = field(default_factory=dict)


class BasePrepTranslator(ABC):
    """Base class for dialect-specific prep translators."""

    @property
    @abstractmethod
    def dialect_name(self) -> str: ...

    @abstractmethod
    def supported_ops(self) -> set[str]: ...

    @abstractmethod
    def translate(
        self, ops: list[PrepOp], table: str, schema: str | None = None,
    ) -> list[str | dict | list]: ...

    def translate_one(
        self, op: PrepOp, table: str, schema: str | None = None,
    ) -> str | dict | list | None:
        results = self.translate([op], table, schema)
        return results[0] if results else None
