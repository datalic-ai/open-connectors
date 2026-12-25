"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_yugabytedb


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_postgresql import YugabyteDBConnector as family_cls

    assert datalic_yugabytedb.YugabyteDBConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_yugabytedb.YugabyteDBConnector.database_type == "yugabytedb"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-yugabytedb").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "yugabytedb"
    assert eps[0].value == "datalic_yugabytedb:YugabyteDBConnector"
