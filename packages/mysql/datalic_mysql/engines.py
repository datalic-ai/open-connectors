"""Wire-compatible engines served by the MySQL driver.

TiDB, SingleStore, PlanetScale, StarRocks, Apache Doris and Aurora MySQL all
speak the MySQL wire protocol, so one ``aiomysql`` driver serves them. They
diverge on exactly the things a read-only analytics connector touches:

* **Read-only sessions.** MySQL / MariaDB / Aurora / PlanetScale honour
  ``START TRANSACTION READ ONLY``. TiDB treats it as a "noop function" and
  errors unless a server switch is on; SingleStore, StarRocks and Doris have
  no read-only transaction at all. On those engines the parser guard is the
  only line, and the README tells the operator to connect with a SELECT-only
  user.
* **Plans.** ``EXPLAIN FORMAT=JSON`` exists only on MySQL-proper servers.
  TiDB, StarRocks and Doris return a text plan; SingleStore spells JSON
  ``EXPLAIN JSON``; ``EXPLAIN ANALYZE`` exists on MySQL 8, TiDB and StarRocks
  only.
* **Version strings.** SingleStore, StarRocks and Doris answer ``VERSION()``
  with a fake MySQL version for client compatibility. The real version comes
  from an engine-specific probe.
* **Catalogs.** ``performance_schema`` statement digests (the slow-query list)
  exist on MySQL-proper servers only.
* **Parser.** StarRocks, Doris and SingleStore have their own sqlglot
  dialects; the read guard parses with them so engine syntax is understood
  rather than refused as unparseable.

Each engine is described once here as data, and the connector reads the
profile instead of branching on the connector key in every method.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

# Plan-statement spellings. ``compose_explain_sql`` in connector.py
# dispatches on these and raises on anything else.
EXPLAIN_MYSQL = "mysql"            # EXPLAIN FORMAT=JSON / EXPLAIN ANALYZE (text tree)
EXPLAIN_MARIADB = "mariadb"        # EXPLAIN FORMAT=JSON / ANALYZE FORMAT=JSON
EXPLAIN_TIDB = "tidb"              # EXPLAIN / EXPLAIN ANALYZE, both a row table
EXPLAIN_SINGLESTORE = "singlestore"  # EXPLAIN JSON; no analyze statement
EXPLAIN_STARROCKS = "starrocks"    # EXPLAIN / EXPLAIN ANALYZE, text lines
EXPLAIN_DORIS = "doris"            # EXPLAIN, text lines; no analyze statement


@dataclass(frozen=True)
class MySQLWireEngine:
    """What one MySQL-wire engine supports, as the connector needs to know it.

    Attributes:
        key: The connector key (``database_type``) this profile belongs to.
        display_name: Engine name used to lead version strings.
        sql_dialect: sqlglot dialect the read guard parses with.
        explain_flavor: One of the ``EXPLAIN_*`` constants.
        read_only_transaction: The server honours ``START TRANSACTION READ
            ONLY`` (defence in depth behind the parser guard).
        version_probe: A single-value query that returns the engine's real
            version, or None when ``VERSION()`` already tells the truth.
        version_pattern: Regex whose first group extracts the version from
            the probe's answer; None keeps the answer whole.
        performance_schema: ``performance_schema`` statement digests exist
            (the slow-query list).
        processlist: ``information_schema.PROCESSLIST`` exists (the
            running-query list).
        default_port: The engine's conventional SQL port.
        tls_default: Hosted endpoints of this engine refuse plain-text
            connections, so TLS is on unless the config turns it off.
    """

    key: str
    display_name: str
    sql_dialect: str
    explain_flavor: str
    read_only_transaction: bool
    version_probe: str | None
    version_pattern: str | None
    performance_schema: bool
    processlist: bool
    default_port: int
    tls_default: bool

    def label_version(self, raw: str) -> str:
        """Render ``raw`` (the probe's answer) as ``"<Engine> <version>"``.

        When the answer does not match the engine's pattern the raw string is
        returned unchanged and the mismatch is logged — a connection pointed
        at a different engine must never be labelled as this one.
        """
        text = (raw or "").strip()
        if self.version_pattern is None:
            return f"{self.display_name} {text}" if text else self.display_name
        match = re.search(self.version_pattern, text, re.IGNORECASE)
        if match:
            return f"{self.display_name} {match.group(1)}"
        logger.warning(
            "[mysql-engine] %s server did not identify as %s: %r",
            self.key, self.display_name, raw,
        )
        return text


TIDB = MySQLWireEngine(
    key="tidb",
    display_name="TiDB",
    sql_dialect="mysql",
    explain_flavor=EXPLAIN_TIDB,
    # TiDB lists START TRANSACTION READ ONLY among its "noop functions": it
    # errors unless tidb_enable_noop_functions is on, and even then does not
    # enforce read-only. The guard is the line.
    read_only_transaction=False,
    version_probe=None,  # VERSION() = "8.0.11-TiDB-v7.5.1"
    version_pattern=r"TiDB-v?([0-9][\w.\-]*)",
    performance_schema=False,
    processlist=True,
    default_port=4000,
    tls_default=False,
)

SINGLESTORE = MySQLWireEngine(
    key="singlestore",
    display_name="SingleStore",
    sql_dialect="singlestore",
    explain_flavor=EXPLAIN_SINGLESTORE,
    read_only_transaction=False,
    version_probe="SELECT @@memsql_version",
    version_pattern=r"^([0-9][\w.\-]*)",
    performance_schema=False,
    processlist=True,
    default_port=3306,
    tls_default=False,
)

PLANETSCALE = MySQLWireEngine(
    key="planetscale",
    display_name="PlanetScale",
    sql_dialect="mysql",
    explain_flavor=EXPLAIN_MYSQL,
    # Vitess (the layer PlanetScale runs) accepts read-only transaction
    # characteristics and forwards them to the MySQL shard.
    read_only_transaction=True,
    version_probe=None,  # VERSION() = "8.0.34-Vitess" on PlanetScale
    version_pattern=r"^([0-9][\w.]*)",
    # PlanetScale does not expose performance_schema to tenants.
    performance_schema=False,
    processlist=True,
    default_port=3306,
    # PlanetScale refuses plain-text connections.
    tls_default=True,
)

STARROCKS = MySQLWireEngine(
    key="starrocks",
    display_name="StarRocks",
    sql_dialect="starrocks",
    explain_flavor=EXPLAIN_STARROCKS,
    read_only_transaction=False,
    version_probe="SELECT current_version()",  # "3.3.5-5e9f8a1"
    version_pattern=r"^([0-9][\w.]*)",
    performance_schema=False,
    processlist=False,
    default_port=9030,
    tls_default=False,
)

DORIS = MySQLWireEngine(
    key="doris",
    display_name="Apache Doris",
    sql_dialect="doris",
    explain_flavor=EXPLAIN_DORIS,
    read_only_transaction=False,
    # "Doris version doris-2.1.7-rc03-443e87e203"
    version_probe="SELECT @@version_comment",
    version_pattern=r"doris-([0-9][\w.]*)",
    performance_schema=False,
    processlist=False,
    default_port=9030,
    tls_default=False,
)

AURORA_MYSQL = MySQLWireEngine(
    key="aurora-mysql",
    display_name="Aurora MySQL",
    sql_dialect="mysql",
    explain_flavor=EXPLAIN_MYSQL,
    read_only_transaction=True,
    # AURORA_VERSION() = "3.05.2"; VERSION() = "8.0.32".
    version_probe="SELECT AURORA_VERSION()",
    version_pattern=r"^([0-9][\w.]*)",
    performance_schema=True,
    processlist=True,
    default_port=3306,
    # RDS endpoints accept TLS; it is on by default for hosted connections.
    tls_default=True,
)

#: Every non-MySQL/MariaDB engine this package serves, by connector key.
ENGINES: dict[str, MySQLWireEngine] = {
    e.key: e for e in (TIDB, SINGLESTORE, PLANETSCALE, STARROCKS, DORIS, AURORA_MYSQL)
}


def engine_for(key: str) -> MySQLWireEngine:
    """Return the profile for connector ``key``; raise on an unknown key."""
    try:
        return ENGINES[key]
    except KeyError:
        raise ValueError(f"unknown MySQL-wire engine: {key!r}") from None


__all__ = [
    "AURORA_MYSQL",
    "DORIS",
    "ENGINES",
    "EXPLAIN_DORIS",
    "EXPLAIN_MARIADB",
    "EXPLAIN_MYSQL",
    "EXPLAIN_SINGLESTORE",
    "EXPLAIN_STARROCKS",
    "EXPLAIN_TIDB",
    "MySQLWireEngine",
    "PLANETSCALE",
    "SINGLESTORE",
    "STARROCKS",
    "TIDB",
    "engine_for",
]
