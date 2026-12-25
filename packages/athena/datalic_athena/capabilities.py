"""Athena feature capabilities.

- ``explain=True`` — Athena supports EXPLAIN (each plan is a billed query
  execution, so EXPLAIN ANALYZE is never issued).
- ``running_queries=True`` / ``kill_query=True`` — the workgroup's query
  executions can be listed (``ListQueryExecutions``) and stopped
  (``StopQueryExecution``).
- ``slow_queries=False`` / ``locks=False`` — Athena exposes no slow-query
  log or lock inventory.
- ``write=False`` — the connector is read-only; UNLOAD/CTAS/INSERT are
  refused before submission.
- ``table_stats=False`` — table sizes live in S3 and are not cheaply
  available.
"""

from datalic_db_core import FeatureCapability

CAPABILITIES = FeatureCapability(
    explain=True,
    slow_queries=False,
    running_queries=True,
    kill_query=True,
    locks=False,
    write=False,
    sample=True,
    table_stats=False,
    database_stats=True,
)
