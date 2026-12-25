"""Query-writing guidance for Qdrant, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here
because the op-document shape belongs to this connector's ``execute()``.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    'ONE JSON object with an op: {"op": "scroll", "collection": "<name>", '
    '"filter": {"must": [{"key": "<field>", "match": {"value": <v>}} | '
    '{"key": "<field>", "range": {"lt": <n>}}]}, "limit": <n>} lists points '
    'with their payload; {"op": "count", "collection": "<name>", '
    '"filter": {...}} counts them. Similarity search needs a query vector, '
    "which you cannot write; answer from payload fields."
)

__all__ = ["AUTHORING_GUIDANCE"]
