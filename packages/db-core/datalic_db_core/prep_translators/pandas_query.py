"""PandasQueryTranslator — NL → pandas query operations for file sources.

When a user asks a question about file data (CSV, Excel, etc.), this
translator generates pandas operations instead of SQL.

Used by the chat flow when the source is a file/sheet, NOT a database.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any


@dataclass
class PandasQuery:
    """A pandas query operation descriptor."""

    method: str  # query, groupby, sort, head, describe, value_counts, select
    table: str | None = None  # which table/sheet to operate on
    params: dict[str, Any] = field(default_factory=dict)


class PandasQueryTranslator:
    """Translate structured query intents into pandas operations.

    This is NOT NL → pandas. The NL → intent part is handled by
    LLM. This translates the intent into a PandasQuery
    that LocalFileConnector can execute.
    """

    @staticmethod
    def from_intent(intent: dict[str, Any]) -> PandasQuery:
        """Convert a query intent dict into a PandasQuery.

        intent shapes:
          {"type": "filter", "expression": "age > 30"}
          {"type": "aggregate", "group_by": ["region"], "agg": "sum"}
          {"type": "sort", "by": ["total"], "ascending": false}
          {"type": "top_n", "n": 10, "by": "revenue"}
          {"type": "describe"}
          {"type": "value_counts", "column": "status"}
          {"type": "select", "columns": ["name", "email"]}
        """
        qtype = intent.get("type", "head")

        if qtype == "filter":
            return PandasQuery(
                method="query",
                params={"expression": intent.get("expression", "True")},
            )

        if qtype == "aggregate":
            return PandasQuery(
                method="groupby",
                params={
                    "by": intent.get("group_by", []),
                    "agg": intent.get("agg", "sum"),
                },
            )

        if qtype == "sort":
            return PandasQuery(
                method="sort",
                params={
                    "by": intent.get("by", []),
                    "ascending": intent.get("ascending", True),
                },
            )

        if qtype == "top_n":
            by = intent.get("by", "")
            n = intent.get("n", 10)
            return PandasQuery(
                method="sort",
                params={"by": [by] if by else [], "ascending": False, "n": n},
            )

        if qtype == "describe":
            return PandasQuery(method="describe")

        if qtype == "value_counts":
            return PandasQuery(
                method="value_counts",
                params={"column": intent.get("column", "")},
            )

        if qtype == "select":
            return PandasQuery(
                method="select",
                params={"columns": intent.get("columns", [])},
            )

        # Default: head
        return PandasQuery(
            method="head",
            params={"n": intent.get("limit", 100)},
        )

    @staticmethod
    def to_dict(query: PandasQuery) -> dict[str, Any]:
        """Convert PandasQuery to dict for LocalFileConnector.execute()."""
        d: dict[str, Any] = {"method": query.method}
        if query.table:
            d["table"] = query.table
        if query.params:
            d["params"] = query.params
        return d


__all__ = ["PandasQuery", "PandasQueryTranslator"]
