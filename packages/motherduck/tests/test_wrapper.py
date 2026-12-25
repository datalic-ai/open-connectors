"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_motherduck


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_duckdb import MotherDuckConnector as family_cls

    assert datalic_motherduck.MotherDuckConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_motherduck.MotherDuckConnector.database_type == "motherduck"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-motherduck").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "motherduck"
    assert eps[0].value == "datalic_motherduck:MotherDuckConnector"
