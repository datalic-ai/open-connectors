"""A filter passed to ``analyze_column`` is checked with the engine's own list of refused functions."""

import pytest

from datalic_db_core import ReadOnlyQueryError
from datalic_postgresql import PostgreSQLConnector


@pytest.mark.parametrize("where", ["pg_read_file('/etc/hosts') <> ''", "pg_terminate_backend(1)", "1=1); DELETE FROM orders; --"])
async def test_a_filter_that_does_more_than_read_is_refused(where):
    connector = PostgreSQLConnector({"host": "localhost"})
    with pytest.raises(ReadOnlyQueryError):
        await connector.analyze_column("orders", "amount", where_clause=where)
