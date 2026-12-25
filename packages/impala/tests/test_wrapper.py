"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_impala


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_hive import ImpalaConnector as family_cls

    assert datalic_impala.ImpalaConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_impala.ImpalaConnector.database_type == "impala"


def test_entry_point_registered_in_this_package():
    eps = [ep for ep in distribution("datalic-impala").entry_points if ep.group == "datalic.connectors"]
    assert [(e.name, e.value) for e in eps] == [("impala", "datalic_impala:ImpalaConnector")]
