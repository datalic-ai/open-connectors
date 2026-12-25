"""Query-writing guidance for Couchbase SQL++ (N1QL), shown to the query author.

The engine's author prompt is dialect-agnostic; db-core asks the registered
connector for this note. It lives here because the accepted statement shape
and the function allowlist are enforced by this connector's read guard.

The text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE Couchbase SQL++ (N1QL) statement as a plain string, starting with "
    "SELECT or WITH (EXPLAIN <select> and INFER <keyspace> are also accepted). "
    "Name every collection by its full backticked path "
    "`<bucket>`.`<scope>`.`<collection>` and give it an alias; qualify fields "
    "through the alias. Read-only: INSERT/UPSERT/UPDATE/DELETE/MERGE, DDL, "
    "transactions, PREPARE/EXECUTE and user-defined functions are refused — only "
    "built-in functions may be called.\n"
    "- Document key: META(<alias>).id\n"
    "- Absent vs null: <alias>.<field> IS MISSING / IS NULL / IS VALUED; "
    "IFMISSINGORNULL(<expr>, <default>)\n"
    "- Arrays: UNNEST <alias>.<array_field> AS <item>; ANY <v> IN <alias>.<array_field> "
    "SATISFIES <v>.<field> = <value> END\n"
    "- Reserved words used as names need backticks: <alias>.`<field>`\n"
    "- Named parameters: $<name>\n"
    "Example: SELECT d.<dimension_field> AS k, COUNT(*) AS n, SUM(d.<numeric_field>) AS total "
    "FROM `<bucket>`.`<scope>`.`<collection>` AS d WHERE d.<field> = \"<value>\" "
    "GROUP BY d.<dimension_field> ORDER BY n DESC LIMIT 50"
)

__all__ = ["AUTHORING_GUIDANCE"]
