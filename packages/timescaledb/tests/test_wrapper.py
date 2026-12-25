"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_timescaledb


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_postgresql import TimescaleDBConnector as family_cls

    assert datalic_timescaledb.TimescaleDBConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_timescaledb.TimescaleDBConnector.database_type == "timescaledb"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-timescaledb").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "timescaledb"
    assert eps[0].value == "datalic_timescaledb:TimescaleDBConnector"
