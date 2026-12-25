"""Entry-point ownership: this package registers only the postgresql key.

The family keys (timescaledb, cockroachdb, supabase, neon) are owned by
their per-provider wrapper packages (datalic-timescaledb etc.), which
depend on this repo and re-export its classes. This repo keeps the
implementation classes but must not register the keys itself, or
installing a wrapper alongside it would double-register them.
"""

from importlib.metadata import entry_points


def test_only_postgresql_key_registered_here():
    eps = {
        e.name: e.value
        for e in entry_points(group="datalic.connectors")
        if e.value.startswith("datalic_postgresql")
    }
    assert eps == {
        "postgresql": "datalic_postgresql:PostgreSQLConnector",
    }


def test_family_classes_still_exported():
    from datalic_postgresql import (
        CockroachDBConnector,
        NeonConnector,
        SupabaseConnector,
        TimescaleDBConnector,
        YugabyteDBConnector,
        GreenplumConnector,
        AlloyDBConnector,
        AuroraPostgresConnector,
    )

    assert TimescaleDBConnector.database_type == "timescaledb"
    assert CockroachDBConnector.database_type == "cockroachdb"
    assert SupabaseConnector.database_type == "supabase"
    assert NeonConnector.database_type == "neon"
    assert YugabyteDBConnector.database_type == "yugabytedb"
    assert GreenplumConnector.database_type == "greenplum"
    assert AlloyDBConnector.database_type == "alloydb"
    assert AuroraPostgresConnector.database_type == "aurora-postgres"
