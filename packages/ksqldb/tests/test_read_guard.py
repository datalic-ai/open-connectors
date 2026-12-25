"""The ksqlDB read guard: an allowlist of read statements, one at a time."""

from __future__ import annotations

import pytest

from datalic_ksqldb.read_guard import KsqlQueryRefused, assert_read_only, check_name


@pytest.mark.parametrize("sql, kind", [
    ("SELECT * FROM orders_by_region;", "pull"),
    ("select id, amount from orders where region = 'EU' limit 5", "pull"),
    ("SELECT region, COUNT(*) FROM orders GROUP BY region EMIT CHANGES;", "push"),
    ("SELECT * FROM t EMIT FINAL LIMIT 3;", "push"),
    ("SHOW STREAMS;", "admin"), ("show tables extended;", "admin"), ("LIST TOPICS;", "admin"),
    ("DESCRIBE orders;", "admin"), ("DESCRIBE orders EXTENDED;", "admin"),
    ("EXPLAIN CTAS_ORDERS_BY_REGION_3;", "admin"), ("EXPLAIN SELECT * FROM t;", "admin"),
    ("-- comment\nSELECT * FROM t;", "pull"),
    ("SELECT * FROM t WHERE note = 'please create; drop it';", "pull"),
])
def test_reads_pass(sql, kind):
    assert assert_read_only(sql).kind == kind


@pytest.mark.parametrize("sql", [
    "CREATE STREAM s (a INT) WITH (KAFKA_TOPIC='x', VALUE_FORMAT='JSON');",
    "CREATE TABLE t AS SELECT region, COUNT(*) FROM s GROUP BY region;",
    "INSERT INTO s (a) VALUES (1);", "INSERT INTO s SELECT * FROM other;",
    "DROP STREAM s DELETE TOPIC;", "DROP TABLE t;", "TERMINATE ALL;", "TERMINATE CSAS_X_1;",
    "PAUSE ALL;", "RESUME q1;", "ALTER STREAM s ADD COLUMN b INT;",
    "SET 'auto.offset.reset'='earliest';", "UNSET 'x';", "DEFINE v = '1';", "UNDEFINE v;",
    "RUN SCRIPT '/tmp/x.sql';", "ASSERT TOPIC x;", "PRINT 'orders' FROM BEGINNING LIMIT 3;",
    "SELECT * FROM t; DROP TABLE t;", "SELECT * FROM t; SELECT * FROM u;",
    "EXPLAIN CREATE TABLE t AS SELECT * FROM s;", "SHOW SOMETHING;", "SELECT * FROM t WHERE a = 'open",
    "/* SELECT */ DROP STREAM s;", "", "   ",
])
def test_writes_and_unknowns_refused(sql):
    with pytest.raises(KsqlQueryRefused):
        assert_read_only(sql)


def test_non_text_refused():
    with pytest.raises(KsqlQueryRefused):
        assert_read_only({"ksql": "SHOW STREAMS;"})


def test_statement_text_is_normalised_with_one_semicolon():
    assert assert_read_only("SELECT * FROM t  ").text == "SELECT * FROM t;"
    assert assert_read_only("SELECT * FROM t LIMIT 2;").has_limit


def test_check_name():
    assert check_name("ORDERS_1") == "ORDERS_1"
    with pytest.raises(KsqlQueryRefused):
        check_name("orders; DROP")
