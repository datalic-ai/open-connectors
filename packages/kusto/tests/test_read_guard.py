"""The KQL read guard: queries pass, management commands and outbound plugins do not."""

from __future__ import annotations

import pytest

from datalic_kusto.read_guard import KqlQueryRefused, assert_read_only, quote_name, strip_literals


@pytest.mark.parametrize("kql", [
    "Logs | take 10",
    "Logs | where Level == 'ERROR' | summarize n=count() by bin(Timestamp, 1h)",
    "let t0 = ago(7d);\nLogs | where Timestamp > t0 | count",
    "Logs | where Message has '.drop table x' | take 5",
    "Logs | where Message contains \"; .set-or-append x <| y\" | take 1",
    "Logs | where Path == @'C:\\temp\\.alter' | take 1",
    "// .drop table Logs\nLogs | take 1",
    "Logs | evaluate bag_unpack(Props) | take 3",
    "print x = 1",
    "['My Table'] | project ['a b'] | take 1",
    "Logs | take 1;",
])
def test_reads_pass(kql):
    assert assert_read_only(kql)


@pytest.mark.parametrize("kql", [
    ".drop table Logs", ".set-or-append T <| Logs", ".ingest inline into table T <| 1",
    ".show tables", "Logs | take 1; .drop table Logs", "Logs | take 1\n.drop table Logs",
    "let x = 1;\n.alter table T policy retention '{}'", "set notruncation; Logs | take 10",
    "externaldata (a:string) [h@'https://example.com/x.csv'] | take 1",
    "Logs | evaluate python(typeof(*), 'result = df')", "Logs | evaluate r(typeof(*), 'x')",
    "evaluate sql_request('Server=x', 'select 1')", "evaluate http_request('https://example.com')",
    "Logs | evaluate hint.distribution = per_node python(typeof(*), 'x')",
    "let x = 1;", "", "  ", "Logs | where a == 'open",
])
def test_writes_and_outbound_calls_refused(kql):
    with pytest.raises(KqlQueryRefused):
        assert_read_only(kql)


def test_non_text_refused():
    with pytest.raises(KqlQueryRefused):
        assert_read_only(["Logs"])


def test_strip_literals_hides_strings_and_comments():
    assert strip_literals("T | where a == 'x;y' // c\n| take 1") == "T | where a == '' \n| take 1"
    assert strip_literals("T | where a == ```multi\nline``` ") == "T | where a == '' "


def test_quote_name():
    assert quote_name("My Table") == "['My Table']"
    with pytest.raises(KqlQueryRefused):
        quote_name("x']; .drop table y; ['")


def test_quoted_and_stripped_names_mean_the_plain_name():
    """A generic name splitter stripped the brackets of ['AppLogs'] and handed back 'AppLogs';
    the table was then "invalid" and every question on it was declined for "no columns"."""
    from datalic_kusto.read_guard import check_name, display_name

    assert check_name("['AppLogs']") == check_name("'AppLogs'") == check_name('["AppLogs"]') == "AppLogs"
    assert display_name("AppLogs") == "AppLogs" and display_name("My Table") == "['My Table']"
