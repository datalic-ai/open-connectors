"""Query-writing guidance for Bigtable, shown to the model that authors a read.

db-core's ``authoring_guidance`` asks the registered connector for this text;
it lives here because the request shape belongs to this connector's
``execute()``. Structure only — placeholders, no business vocabulary.
"""
from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the read as ONE JSON object — not SQL, not cbt commands, not client "
    "code. Bigtable reads rows by row key, so pick the narrowest shape:\n"
    '- One row: {"table": "<table>", "row_key": "<key>"}\n'
    '- Several rows: {"table": "<table>", "row_keys": ["<key>", "<key>"]}\n'
    '- Key prefix scan: {"table": "<table>", "prefix": "<key prefix>"}\n'
    '- Key range scan: {"table": "<table>", "start": "<first key>", "end": "<key after the last>"} '
    "(start inclusive, end exclusive; either may be omitted)\n"
    '- Bounded scan from the first row: {"table": "<table>", "limit": <n>}\n'
    'Optional on every shape: "columns": ["<family>", "<family>:<qualifier>"] to '
    'narrow the cells, and "limit": <n> (default 100, max 10000). Each result '
    'row has "row_key" plus one "<family>:<qualifier>" field holding the latest '
    "cell value. There is no server-side filter on cell values, join or "
    "aggregation — design row-key prefixes/ranges to select rows, then "
    "aggregate the returned rows. Read-only: mutations, deletes and admin "
    "calls are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
