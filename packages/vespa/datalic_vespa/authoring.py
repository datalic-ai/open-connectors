"""Query-writing guidance for Vespa, shown to the model that authors a query.

db-core (:func:`datalic_db_core.authoring_guidance`) asks the registered
connector for this text; it lives here because the request shape belongs to
this connector's ``execute()``. Symptom it prevents: a model writing a
``/search/?yql=`` URL, a document API call or SQL.

Structure only — placeholders, no business vocabulary.
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write the query as ONE JSON object of Vespa Query API parameters — no "
    'URL, no HTTP verb, no SQL. Shape: {"yql": "select <fields or *> from '
    '<schema> where <condition> order by <field> desc limit <n>", "hits": <n>, '
    '"offset": <n>, "ranking": "<rank profile>", "query": "<user text for '
    'userQuery()>"}. yql is exactly one select statement. Conditions: '
    '<string_field> contains "<value>", <numeric_field> >= <n>, '
    "range(<field>, <low>, <high>), <field> in (<a>, <b>), userQuery(), true, "
    "joined with and / or / !( ). For counts, group-bys and metrics append a "
    "grouping pipe and use limit 0: select * from <schema> where true limit 0 "
    "| all(group(<attribute>) max(<n>) order(-count()) each(output(count(), "
    "sum(<numeric_attribute>), avg(<numeric_attribute>)))) — each group comes "
    "back as one row: the attribute as the key column, count, and one column "
    "per output; nest all(group(...)) inside each(...) for two-level "
    "breakdowns. Group and sort only on attribute fields (see the field "
    "descriptions). Read-only: only search runs.\n"
    "Example: "
    '{"yql": "select * from <schema> where <numeric_field> >= <low> limit 0 | '
    'all(group(<keyword_field>) max(20) order(-count()) each(output(count(), '
    'sum(<numeric_field>))))"}'
)

__all__ = ["AUTHORING_GUIDANCE"]
