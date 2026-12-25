"""Query-writing guidance for CQL, shown to the model that authors a query.

The engine's author prompt is dialect-agnostic; it asks db-core
(:func:`datalic_db_core.authoring_guidance`) for a per-dialect note, and
db-core asks the registered connector for this text. It lives here because
the rules belong to CQL on Apache Cassandra and ScyllaDB, which this package
serves.

Symptom it prevents: CQL looks like SQL, so a model with no note writes SQL
habits — joins, GROUP BY on any column, filters on non-key columns — and the
server refuses them ("Cannot execute this query as it might involve data
filtering").

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE CQL SELECT statement — CQL is not SQL. Rules the server "
    "enforces:\n"
    "- Restrict every partition key column with = or IN in WHERE; "
    "clustering columns may then be filtered in their declared order "
    "(=, then one range on the next column).\n"
    "- There are no joins and no subqueries. GROUP BY works only on the "
    "primary key columns, in key order.\n"
    "- Filtering on a regular (non-key) column needs ALLOW FILTERING and "
    "scans the data; prefer a key filter or an indexed column.\n"
    "- ORDER BY is only allowed on clustering columns inside one partition.\n"
    "- Bound the result with LIMIT <n>; PER PARTITION LIMIT <n> caps rows "
    "per partition.\n"
    "- Qualify the table as <keyspace>.<table>.\n"
    "Read-only: INSERT, UPDATE, DELETE, BATCH and schema changes are refused.\n"
    "Example: SELECT <column>, <column> FROM <keyspace>.<table> "
    "WHERE <partition_key> = <value> AND <clustering_column> >= <value> "
    "LIMIT 100"
)

__all__ = ["AUTHORING_GUIDANCE"]
