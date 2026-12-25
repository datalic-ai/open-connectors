"""
Connector auto-discovery registry.

Discovers installed datalic-* database packages via Python entry_points.
Each package registers its connector class in pyproject.toml:

    [project.entry-points."datalic.connectors"]
    postgresql = "datalic_postgresql:PostgreSQLConnector"

The registry scans all installed packages at startup and builds a map
of database_type -> connector_class.
"""

from __future__ import annotations

import logging
from typing import Any

logger = logging.getLogger(__name__)


class ConnectorRegistry:
    """Auto-discover and manage datalic-* database connectors."""

    _connectors: dict[str, type] = {}
    _discovered: bool = False

    @classmethod
    def discover(cls) -> None:
        """Scan installed packages for datalic.connectors entry points."""
        if cls._discovered:
            return

        try:
            from importlib.metadata import entry_points

            eps = entry_points()
            # Python 3.12+ returns a SelectableGroups, earlier returns dict
            if isinstance(eps, dict):
                datalic_eps = eps.get("datalic.connectors", [])
            else:
                datalic_eps = eps.select(group="datalic.connectors")

            for ep in datalic_eps:
                try:
                    connector_cls = ep.load()
                    db_type = getattr(connector_cls, "database_type", ep.name)
                    cls._connectors[str(db_type)] = connector_cls
                    logger.debug("Registered connector: %s -> %s", db_type, connector_cls.__name__)
                except Exception as e:
                    logger.warning("Failed to load connector '%s': %s", ep.name, e)

        except Exception as e:
            logger.warning("Entry point discovery failed: %s", e)

        cls._discovered = True
        logger.info("Discovered %d database connectors", len(cls._connectors))

    @classmethod
    def register(cls, database_type: str, connector_class: type) -> None:
        """Manually register a connector (for testing or dynamic loading)."""
        cls._connectors[database_type] = connector_class

    @classmethod
    def unregister(cls, database_type: str) -> bool:
        """Forget a connector (its package was removed while the process runs); True if it was registered."""
        return cls._connectors.pop(database_type, None) is not None

    @classmethod
    def get(cls, database_type: str) -> type | None:
        """Get connector class by database type."""
        if not cls._discovered:
            cls.discover()
        return cls._connectors.get(database_type)

    @classmethod
    def create(cls, database_type: str, config: dict[str, Any]) -> Any:
        """Create a connector instance by database type."""
        connector_cls = cls.get(database_type)
        if connector_cls is None:
            available = ", ".join(sorted(cls._connectors.keys())) or "(none)"
            raise ValueError(
                f"No connector for '{database_type}'. "
                f"Install: pip install datalic-{database_type}\n"
                f"Available: {available}"
            )
        return connector_cls(config)

    @classmethod
    def list_available(cls) -> list[str]:
        """List all registered database types."""
        if not cls._discovered:
            cls.discover()
        return sorted(cls._connectors.keys())

    @classmethod
    def enforces_access_policy(cls, database_type: str) -> bool:
        """True when this dialect's driver can enforce an access policy.

        A governed connection is only governed if the driver overrides
        ``apply_access_policy``; the base implementation raises. A caller that
        registers a governed connection must consult this first and refuse with
        :class:`~datalic_db_core.access_policy_port.EnforcementUnsupported`
        rather than run a policy the driver ignores. Enforcement is never
        granted by omission.

        An unknown or uninstalled dialect is False — nothing can be enforced by
        a driver that is not there.
        """
        from datalic_db_core.access_policy_port import (
            ENFORCEMENT_UNSUPPORTED,
            driver_enforces_access_policy,
        )

        if database_type in ENFORCEMENT_UNSUPPORTED:
            return False
        connector_cls = cls.get(database_type)
        if connector_cls is None:
            return False
        return driver_enforces_access_policy(connector_cls)

    @classmethod
    def is_available(cls, database_type: str) -> bool:
        """Check if a connector is installed for the given database type."""
        if not cls._discovered:
            cls.discover()
        return database_type in cls._connectors

    @classmethod
    def reset(cls) -> None:
        """Reset registry (for testing)."""
        cls._connectors.clear()
        cls._discovered = False
