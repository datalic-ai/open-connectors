"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_keydb


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_redis import KeyDBConnector as family_cls

    assert datalic_keydb.KeyDBConnector is family_cls


def test_database_type_is_wrapper_key():
    """The class reports the wrapper's own connector key."""
    assert datalic_keydb.KeyDBConnector.database_type == "keydb"


def test_entry_point_registered_in_this_package():
    """This package, not the family, owns the connector key."""
    eps = [
        ep
        for ep in distribution("datalic-keydb").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "keydb"
    assert eps[0].value == "datalic_keydb:KeyDBConnector"
