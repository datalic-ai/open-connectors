"""System-namespace refusal for governed connections — the shared check.

An access policy's deny-by-default floor only covers objects the driver
lists. System catalogs (``pg_catalog``, ``information_schema``,
``mysql``, Mongo's ``admin`` database, …) are never in a driver's
object listing, so a query touching ONLY them slips past the governed
object scan and runs unscoped — revealing, at minimum, the names of
every object the policy deliberately hides from listings.

The check is split the same way as the access policy itself:

* **Which namespaces are system namespaces is dialect knowledge** —
  each driver declares its own list as a module constant and exposes it
  on the connector as ``governed_denied_namespaces``.
* **The refusal logic is defined once, here** — a whole-word,
  case-insensitive token scan of the payload's text form, the same
  technique the governed object scan uses. It never parses the dialect.

Over-matching is the accepted trade-off: a payload that merely mentions
a system-namespace token (say, in a string literal) is refused even
though it might have been harmless. That errs on the fail-closed side —
the caller can rephrase; an unscoped read cannot be un-run.

This module is pure: no I/O, no import-time side effects.
"""

from __future__ import annotations

import json
import re
from typing import Any, Iterable

from datalic_db_core.access_policy_port import AccessDenied


def payload_text_form(payload: Any) -> str:
    """The text a namespace scan runs over — payload or its serialization.

    Strings scan as themselves; structured payloads (aggregation
    pipelines, search documents) scan as their JSON serialization, so a
    namespace referenced anywhere inside a document form is still seen.
    """
    if isinstance(payload, str):
        return payload
    try:
        return json.dumps(payload, default=str)
    except (TypeError, ValueError):
        return str(payload)


def assert_no_denied_namespaces(
    payload: Any, namespaces: Iterable[str]
) -> None:
    """Refuse ``payload`` if it references any of ``namespaces``.

    ``namespaces`` is the driver's dialect-specific system-namespace
    list (schema names, system database names, or reserved object-name
    tokens like ``sqlite_master``). Matching is whole-word and
    case-insensitive over the payload's text form. Raises
    :class:`~datalic_db_core.access_policy_port.AccessDenied` on the
    first match — the query never reaches the database.
    """
    text = payload_text_form(payload).lower()
    for namespace in namespaces:
        if not namespace:
            continue
        token = re.escape(namespace.lower())
        if re.search(rf"(?<![A-Za-z0-9_$]){token}(?![A-Za-z0-9_$])", text):
            raise AccessDenied(
                f"query references the system namespace {namespace!r}, "
                f"which is outside the governed object catalog — refusing "
                f"on a governed connection (fail closed). System catalogs "
                f"can reveal objects the access policy hides; query the "
                f"granted objects instead."
            )


__all__ = ["assert_no_denied_namespaces", "payload_text_form"]
