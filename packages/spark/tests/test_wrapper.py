"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_spark


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_hive import SparkConnector as family_cls

    assert datalic_spark.SparkConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_spark.SparkConnector.database_type == "spark"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-spark").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "spark"
    assert eps[0].value == "datalic_spark:SparkConnector"


def test_connect_extra_points_at_the_family_extra():
    reqs = distribution("datalic-spark").requires or []
    assert any("datalic-hive[spark-connect]" in r and "extra == \"connect\"" in r for r in reqs)
