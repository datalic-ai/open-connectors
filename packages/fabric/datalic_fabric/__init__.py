"""Datalic Microsoft Fabric SQL endpoint connector — a thin wrapper package.

Microsoft Fabric SQL endpoint speaks TDS / T-SQL, so the driver lives in the family package
``datalic-sqlserver`` (``datalic_sqlserver.azure``). This package only
re-exports :class:`FabricConnector` and registers the ``fabric`` connector key,
so it is installable on its own:

    pip install datalic-fabric

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible services.
"""

from datalic_sqlserver import FabricConnector

__all__ = ["FabricConnector"]
