"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_dragonfly


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_redis import DragonflyConnector as family_cls

    assert datalic_dragonfly.DragonflyConnector is family_cls


def test_database_type_is_wrapper_key():
    """The class reports the wrapper's own connector key."""
    assert datalic_dragonfly.DragonflyConnector.database_type == "dragonfly"


def test_entry_point_registered_in_this_package():
    """This package, not the family, owns the connector key."""
    eps = [
        ep
        for ep in distribution("datalic-dragonfly").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "dragonfly"
    assert eps[0].value == "datalic_dragonfly:DragonflyConnector"
