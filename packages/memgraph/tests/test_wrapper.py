"""The wrapper must add nothing: same class object, right key, entry point present."""

from importlib.metadata import distribution

import datalic_memgraph


def test_reexport_is_family_class():
    """Re-export is the family class itself — not a copy, not a subclass."""
    from datalic_neo4j import MemgraphConnector as family_cls

    assert datalic_memgraph.MemgraphConnector is family_cls


def test_database_type_is_wrapper_key():
    assert datalic_memgraph.MemgraphConnector.database_type == "memgraph"


def test_entry_point_registered_in_this_package():
    eps = [
        ep
        for ep in distribution("datalic-memgraph").entry_points
        if ep.group == "datalic.connectors"
    ]
    assert len(eps) == 1
    assert eps[0].name == "memgraph"
    assert eps[0].value == "datalic_memgraph:MemgraphConnector"


def test_registry_resolves_the_key_to_the_family_class():
    """The platform resolves connectors by key through the entry-point registry."""
    from datalic_db_core import ConnectorRegistry

    assert ConnectorRegistry.get("memgraph") is datalic_memgraph.MemgraphConnector
