"""Druid read-only guard: shared bypass corpus plus Druid-specific cases.

Symptom that motivated this: a keyword guard cannot see structure, so a
data-modifying CTE, ``SELECT ... INTO``, a second statement after ``;``,
and — Druid-specific — a SELECT over ``EXTERN(...)`` / the ``http`` table
function (which makes the broker fetch an arbitrary URL) all looked like
reads. Each attack below must be refused; each read must still run.
"""

from __future__ import annotations

import logging

import pytest
from datalic_db_core.read_only import ReadOnlyViolationError
from datalic_db_core.read_guard import ReadOnlyQueryError
from datalic_db_core.read_guard_corpus import BYPASS_ATTEMPTS, LEGITIMATE_READS

from datalic_druid.read_guard import enforce_druid_read_only, raise_if_not_read_only

DIALECT_BYPASSES = [
    "INSERT INTO wiki SELECT * FROM wiki2 PARTITIONED BY DAY",
    "REPLACE INTO wiki OVERWRITE ALL SELECT * FROM wiki2 PARTITIONED BY ALL",
    "SELECT * FROM TABLE(EXTERN('{\"type\":\"http\",\"uris\":[\"http://169.254.169.254/\"]}',"
    " '{\"type\":\"json\"}', '[{\"name\":\"a\",\"type\":\"string\"}]'))",
    "SELECT * FROM TABLE(http(userName => 'u', uris => ARRAY['http://internal/x']))",
    "SELECT * FROM TABLE(localfiles(baseDir => '/etc', filter => 'passwd'))",
    "SELECT * FROM TABLE(s3(uris => ARRAY['s3://bucket/x']))",
    "SELECT * FROM TABLE(inline(data => ARRAY['a,b'], format => 'csv'))",
    "SET sqlTimeZone = 'UTC'; SELECT 1",
    "SET useApproximateCountDistinct = false",
    "WITH x AS (SELECT * FROM TABLE(EXTERN('{}', '{}', '[]'))) SELECT * FROM x",
]

DIALECT_READS = [
    "SELECT TIME_FLOOR(__time, 'PT1H') AS h, COUNT(*) AS n FROM wiki GROUP BY 1",
    "SELECT page, SUM(added) FROM wiki WHERE __time >= CURRENT_TIMESTAMP - INTERVAL '1' DAY "
    "GROUP BY page ORDER BY 2 DESC LIMIT 10",
    "SELECT APPROX_COUNT_DISTINCT(\"user\") FROM \"druid\".\"wiki\"",
    "SELECT * FROM sys.segments WHERE datasource = 'wiki'",
    "SELECT * FROM INFORMATION_SCHEMA.TABLES",
    "SELECT k, v FROM lookup.countries",
    "SELECT FLOOR(__time TO DAY) AS d, COUNT(*) FROM wiki GROUP BY 1",
]


@pytest.fixture(autouse=True)
def _quiet(caplog):
    caplog.set_level(logging.ERROR)


@pytest.mark.parametrize("sql", [*BYPASS_ATTEMPTS, *DIALECT_BYPASSES])
def test_bypass_is_refused(sql):
    with pytest.raises(ReadOnlyQueryError):
        enforce_druid_read_only(sql)


@pytest.mark.parametrize("sql", DIALECT_BYPASSES)
def test_bypass_is_refused_with_the_canonical_read_only_error(sql):
    with pytest.raises(ReadOnlyViolationError):
        raise_if_not_read_only(sql)


@pytest.mark.parametrize("sql", [*LEGITIMATE_READS, *DIALECT_READS])
def test_legitimate_read_is_accepted(sql):
    enforce_druid_read_only(sql)
    raise_if_not_read_only(sql)
