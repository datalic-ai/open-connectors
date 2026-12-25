"""Every driver's ``analyze_column`` accepts the one call shape callers use.

The SDK executor profiles a column with
``analyze_column(table=..., column=..., where_clause=..., top_n=..., schema=...)``.
Symptom that motivated this gate: the MongoDB driver's ``analyze_column`` had
no ``schema`` parameter, so every Mongo column profile in ``describe_dataset``
failed with ``TypeError: unexpected keyword argument 'schema'`` (Elasticsearch
and OpenSearch had the same gap). A dialect without a schema level accepts the
argument and ignores it.

Like the access-policy coverage gate, this enumerates DECLARED connector entry
points rather than the registry, so a driver that fails to import is reported
instead of silently shrinking the checked set.
"""
from __future__ import annotations

import inspect
from importlib.metadata import entry_points

import pytest

from datalic_db_core import ANALYZE_COLUMN_PARAMS, SupportsAnalyzeColumn

ENTRY_POINT_GROUP = "datalic.connectors"

# Drivers whose analyze_column must be checked on every dev machine / CI job.
REQUIRED = frozenset({
    "postgresql", "mysql", "sqlite", "duckdb", "mongodb", "elasticsearch", "opensearch",
    # Wire-compatible wrapper keys (served by a family driver)
    "tidb", "singlestore", "planetscale", "starrocks", "doris", "aurora-mysql",
    "yugabytedb", "greenplum", "alloydb", "aurora-postgres", "dragonfly", "keydb",
    "memgraph", "synapse", "fabric", "motherduck", "spark",
    # Own drivers
    "saphana", "db2", "teradata", "vertica", "exasol", "firebird", "informix",
    "druid", "pinot", "dremio", "hive", "firebolt", "questdb", "tdengine",
    "couchbase", "firestore", "arangodb", "neptune", "cosmosdb", "couchdb", "ravendb",
    "solr", "meilisearch", "typesense", "algolia", "vespa", "lancedb", "turbopuffer",
    "bigtable", "hbase", "aerospike", "azuretable", "prometheus", "victoriametrics",
    "kdb",
    # Files and lakes
    "files", "objectstore", "s3", "gcs", "azureblob", "iceberg", "delta", "googlesheets",
})


def _accepts(fn, name: str) -> bool:
    params = inspect.signature(fn).parameters
    if name in params:
        return params[name].kind in (
            inspect.Parameter.POSITIONAL_OR_KEYWORD, inspect.Parameter.KEYWORD_ONLY,
        )
    return any(p.kind is inspect.Parameter.VAR_KEYWORD for p in params.values())


@pytest.fixture(scope="module")
def implementers() -> dict[str, type]:
    found: dict[str, type] = {}
    unimportable: dict[str, Exception] = {}
    for ep in entry_points().select(group=ENTRY_POINT_GROUP):
        try:
            cls = ep.load()
        except Exception as e:  # noqa: BLE001 — reported by the required check
            unimportable[ep.name] = e
            continue
        if callable(getattr(cls, "analyze_column", None)):
            found[ep.name] = cls
    missing = sorted(REQUIRED - set(found))
    assert not missing, (
        f"required drivers were not checked: "
        f"{[(m, repr(unimportable.get(m, 'no analyze_column / not installed'))) for m in missing]}"
    )
    return found


def test_every_analyze_column_accepts_the_shared_parameters(implementers) -> None:
    bad = {
        name: [p for p in ANALYZE_COLUMN_PARAMS if not _accepts(cls.analyze_column, p)]
        for name, cls in implementers.items()
    }
    bad = {k: v for k, v in bad.items() if v}
    assert not bad, (
        f"these drivers' analyze_column reject parameters callers pass by name: "
        f"{bad}. Accept them (ignore ``schema`` where the dialect has no schema level)."
    )


def test_implementers_satisfy_the_runtime_protocol(implementers) -> None:
    for name, cls in implementers.items():
        assert issubclass(cls, SupportsAnalyzeColumn), name


def test_protocol_parameters_are_pinned() -> None:
    assert ANALYZE_COLUMN_PARAMS == ("table", "column", "where_clause", "top_n", "schema")
    params = list(inspect.signature(SupportsAnalyzeColumn.analyze_column).parameters)
    assert tuple(params[1:]) == ANALYZE_COLUMN_PARAMS


def test_a_driver_missing_schema_is_caught() -> None:
    class _Old:
        async def analyze_column(self, table, column, where_clause=None, top_n=10):
            return {}

    assert not _accepts(_Old.analyze_column, "schema")
