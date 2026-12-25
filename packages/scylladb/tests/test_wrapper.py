"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_scylladb


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_cassandra import ScyllaDBConnector as family_cls

    assert datalic_scylladb.ScyllaDBConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_scylladb.ScyllaDBConnector.database_type == "scylladb"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-scylladb").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "scylladb"
    assert eps[0].value == "datalic_scylladb:ScyllaDBConnector"


def test_family_package_does_not_register_the_key():
    """Only this wrapper owns "scylladb"; a family-side duplicate would double-register it."""
    names = [
        ep.name
        for ep in distribution("datalic-cassandra").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert names == ["cassandra"]
