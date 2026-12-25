"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_documentdb


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_mongodb import DocumentDBConnector as family_cls

    assert datalic_documentdb.DocumentDBConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_documentdb.DocumentDBConnector.database_type == "documentdb"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-documentdb").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "documentdb"
    assert eps[0].value == "datalic_documentdb:DocumentDBConnector"
