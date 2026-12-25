"""Datalic PlanetScale connector — a thin wrapper package.

PlanetScale speaks the MySQL wire protocol, so the driver lives in the family
package ``datalic-mysql``. This package only re-exports
:class:`PlanetScaleConnector` and registers the ``planetscale`` connector key, so PlanetScale is
installable on its own:

    pip install datalic-planetscale

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_mysql import PlanetScaleConnector

__all__ = ["PlanetScaleConnector"]
