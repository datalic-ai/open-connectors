"""Datalic Supabase connector — a thin wrapper package.

Supabase is hosted PostgreSQL, so the driver lives in the family package ``datalic-postgresql``.
This package only re-exports the already implemented
:class:`SupabaseConnector` and registers the ``supabase`` connector key, so
Supabase is installable on its own:

    pip install datalic-supabase

Never add driver logic here — one shared driver means no behavior drift
between wire-compatible providers.
"""

from datalic_postgresql import SupabaseConnector

__all__ = ["SupabaseConnector"]
