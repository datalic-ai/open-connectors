"""Tests for the query-result count protocol.

Pins the ``SupportsQueryCount`` ``isinstance`` gate and keeps it independent of
``SupportsRowCount`` — a driver that can count a named table need not be able to
count an arbitrary query result, and vice versa.
"""

from datalic_db_core import SupportsQueryCount, SupportsRowCount


class _MockQueryCounter:
    async def count_query(self, query):
        return 7


class _MockTableCounter:
    async def count_rows(self, table, schema=None):
        return 3


def test_isinstance_gate_recognizes_query_counter():
    assert isinstance(_MockQueryCounter(), SupportsQueryCount)


def test_query_count_is_independent_of_table_count():
    # Counting a query result and counting a named table are separate
    # affordances — a driver may implement one without the other.
    assert not isinstance(_MockTableCounter(), SupportsQueryCount)
    assert not isinstance(_MockQueryCounter(), SupportsRowCount)
