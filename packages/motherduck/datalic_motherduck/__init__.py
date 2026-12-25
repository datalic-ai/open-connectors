"""Datalic MotherDuck connector — a thin wrapper package.

MotherDuck is DuckDB in the cloud (opened by the same ``duckdb`` package with
an ``md:`` path), so the driver lives in the family package ``datalic-duckdb``
(``datalic_duckdb.motherduck``). This package only re-exports
:class:`MotherDuckConnector` and registers the ``motherduck`` connector key:

    pip install datalic-motherduck

Never add driver logic here — one shared driver means no behavior drift.
"""

from datalic_duckdb import MotherDuckConnector

__all__ = ["MotherDuckConnector"]
