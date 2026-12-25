"""The session reads and buckets time in UTC.

Symptom that motivated this: on a Postgres server set to Europe/London,
``date_trunc('month', order_date)`` of September came back from asyncpg as
``2026-08-31T23:00:00Z`` (asyncpg returns timestamptz in UTC, the session
bucketed at London midnight), so the app showed the month as August. Two
plans of one question could also cut month boundaries differently on
computers in different zones.
"""
from datalic_postgresql.connector import CockroachDBConnector, PostgreSQLConnector


def test_the_pool_opens_every_session_in_utc():
    kwargs = PostgreSQLConnector({"database": "t"})._pool_kwargs()
    assert kwargs["server_settings"] == {"timezone": "UTC"}


def test_a_flavor_keeps_the_utc_session():
    assert CockroachDBConnector({"database": "t"})._pool_kwargs()["server_settings"]["timezone"] == "UTC"


def test_a_flavor_can_leave_the_server_default():
    class NoZone(PostgreSQLConnector):
        SESSION_TIMEZONE = None

    assert "server_settings" not in NoZone({"database": "t"})._pool_kwargs()
