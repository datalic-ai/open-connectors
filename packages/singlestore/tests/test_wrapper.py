"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_singlestore


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_mysql import SingleStoreConnector as family_cls

    assert datalic_singlestore.SingleStoreConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_singlestore.SingleStoreConnector.database_type == "singlestore"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-singlestore").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "singlestore"
    assert eps[0].value == "datalic_singlestore:SingleStoreConnector"


def test_registry_resolves_key_to_family_class():
    from datalic_db_core import ConnectorRegistry

    ConnectorRegistry.reset()
    assert ConnectorRegistry.get("singlestore") is datalic_singlestore.SingleStoreConnector
