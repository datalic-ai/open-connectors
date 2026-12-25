"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_starrocks


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_mysql import StarRocksConnector as family_cls

    assert datalic_starrocks.StarRocksConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_starrocks.StarRocksConnector.database_type == "starrocks"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-starrocks").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "starrocks"
    assert eps[0].value == "datalic_starrocks:StarRocksConnector"


def test_registry_resolves_key_to_family_class():
    from datalic_db_core import ConnectorRegistry

    ConnectorRegistry.reset()
    assert ConnectorRegistry.get("starrocks") is datalic_starrocks.StarRocksConnector
