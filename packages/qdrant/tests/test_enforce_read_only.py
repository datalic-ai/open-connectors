"""``enforce_read_only`` proves a query object is a read, whatever
``allow_writes`` says.

Symptom that motivated this: a governed connection (one with an access
policy) could not run any qdrant query, because the SDK had no driver guard to
prove a query object was a read and refused every one.
"""

from __future__ import annotations

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError

from datalic_qdrant import QdrantConnector


def _conn(**extra):
    return QdrantConnector({"url": "http://localhost", **extra})


def test_a_read_op_passes():
    _conn().enforce_read_only({"op": "search", "collection": "c"})


def test_a_json_string_is_parsed():
    _conn().enforce_read_only('{"op": "search", "collection": "c"}')


@pytest.mark.parametrize("extra", [{}, {"allow_writes": True}])
def test_a_write_op_is_refused_even_when_writes_are_allowed(extra):
    with pytest.raises(ReadOnlyViolationError):
        _conn(**extra).enforce_read_only({"op": "upsert", "collection": "c"})


@pytest.mark.parametrize("query", [{"op": "nope"}, {}, ["search"]])
def test_unknown_or_malformed_is_refused(query):
    with pytest.raises(ValueError):
        _conn().enforce_read_only(query)
