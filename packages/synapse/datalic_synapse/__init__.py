"""Datalic Azure Synapse SQL connector — a thin wrapper package.

Azure Synapse SQL speaks TDS / T-SQL, so the driver lives in the family package
``datalic-sqlserver`` (``datalic_sqlserver.azure``). This package only
re-exports :class:`SynapseConnector` and registers the ``synapse`` connector key,
so it is installable on its own:

    pip install datalic-synapse

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible services.
"""

from datalic_sqlserver import SynapseConnector

__all__ = ["SynapseConnector"]
