"""Query-writing guidance for KQL, shown to the model that authors a query.

KQL is a pipe language: a model that writes SQL gets parse errors, and one
that reaches for management commands (``.show``, ``.set``) gets refused. The
text describes structure only (placeholders, no business vocabulary).
"""

from __future__ import annotations

AUTHORING_GUIDANCE = (
    "Write ONE KQL (Kusto Query Language) query — a pipe language, not SQL:\n"
    "<table> | where <cond> | summarize <name>=<agg>(<col>) by <col> | order by <name> desc | take <n>\n"
    "- Start with the table name; chain operators with '|'. Names with spaces or symbols: ['<name>'].\n"
    "- Filter: where <col> == '<value>' (== is case-sensitive, =~ is not), has / contains for text, "
    "between (<a> .. <b>), in (<list>).\n"
    "- Aggregate: summarize count(), dcount(<col>), sum(<col>), avg(<col>), percentile(<col>, 95) "
    "by <col>, bin(<time_col>, 1d).\n"
    "- Time: ago(7d), now(), startofmonth(<t>), format_datetime(<t>, 'yyyy-MM').\n"
    "- Shape: project <cols>, extend <name>=<expr>, top <n> by <col> desc, join kind=inner (<other>) on <key>.\n"
    "- let <name> = <expr>; statements may come first; the query ends with one tabular expression.\n"
    "- Always cap results with take <n> or top <n>.\n"
    "Read-only: management commands (anything starting with '.'), set statements, externaldata and the "
    "python / r / sql_request / http_request plugins are refused."
)

__all__ = ["AUTHORING_GUIDANCE"]
