"""A filter passed to ``analyze_column`` is checked with the engine's own list of refused functions."""

import pytest

from datalic_db_core import ReadOnlyQueryError
from datalic_mysql import MySQLConnector


@pytest.mark.parametrize("where", ["LOAD_FILE('/etc/hosts') <> ''", "SLEEP(20) = 0", "1=1); DELETE FROM orders; --"])
async def test_a_filter_that_does_more_than_read_is_refused(where):
    connector = MySQLConnector({"host": "localhost", "database": "shop"})
    with pytest.raises(ReadOnlyQueryError):
        await connector.analyze_column("orders", "amount", where_clause=where)
