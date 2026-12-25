"""Query-writing guidance for Azure Table Storage, shown to the model that authors a read.

db-core's ``authoring_guidance`` asks the registered connector for this text;
it lives here because the request shape belongs to this connector's
``execute()``. Structure only — placeholders, no business vocabulary.
"""
from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the read as ONE JSON object — not SQL, not a REST URL, not client "
    "code. Entities are addressed by PartitionKey and RowKey; pick the "
    "narrowest shape:\n"
    '- One entity: {"table": "<table>", "partition_key": "<pk>", "row_key": "<rk>"}\n'
    '- One partition: {"table": "<table>", "partition_key": "<pk>"}\n'
    '- Filtered query: {"table": "<table>", "filter": "<OData filter>"} '
    '(may also carry "partition_key" to stay inside one partition)\n'
    '- Bounded list: {"table": "<table>", "limit": <n>}\n'
    "The filter is an OData expression over property names and literals only: "
    "comparisons eq ne gt ge lt le, logic and or not, parentheses; literals "
    "'<text>' (double a quote inside: ''), numbers (an Int64 literal ends in L), "
    "true/false, datetime'<ISO-8601 UTC>', guid'<uuid>'. Example: "
    "\"<property> ge 10 and <other_property> eq '<value>'\". No functions, "
    "no $-options, no @parameters. Optional: \"select\": [\"<property>\", ...] "
    'and "limit": <n> (default 100, max 10000). Results come back in '
    "PartitionKey, RowKey order; there is no server-side join, sort or "
    "aggregation — aggregate the returned rows. Read-only: entity writes, "
    "transactions and table admin are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
