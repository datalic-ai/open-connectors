"""In-memory fakes for the HiveServer2 DB-API and a Spark Connect session.

Both route a statement to a canned ``(columns, rows)`` answer by substring
and record every statement sent, so tests assert on what the connector
actually ran.
"""

from __future__ import annotations

from typing import Any


class Router:
    def __init__(self) -> None:
        self.sent: list[str] = []
        self.answers: list[tuple[str, list[str], list[tuple]]] = []
        self.errors: dict[str, Exception] = {}

    def on(self, needle: str, columns: list[str], rows: list[tuple]) -> None:
        # Later registrations win, so a test can override a default.
        self.answers.insert(0, (needle, columns, rows))

    def fail(self, needle: str, exc: Exception) -> None:
        self.errors[needle] = exc

    def answer(self, sql: str) -> tuple[list[str], list[tuple]]:
        self.sent.append(sql)
        for needle, exc in self.errors.items():
            if needle in sql:
                raise exc
        for needle, cols, rows in self.answers:
            if needle in sql:
                return cols, rows
        return ["_c0"], [(1,)]


class FakeCursor:
    def __init__(self, router: Router) -> None:
        self._router = router
        self.description: list[tuple] | None = None
        self._rows: list[tuple] = []
        self.closed = False

    def execute(self, sql: str) -> None:
        cols, rows = self._router.answer(sql)
        self.description = [(c, "STRING_TYPE", None, None, None, None, True) for c in cols]
        self._rows = list(rows)

    def fetchall(self) -> list[tuple]:
        rows, self._rows = self._rows, []
        return rows

    def fetchmany(self, size: int) -> list[tuple]:
        rows, self._rows = self._rows[:size], self._rows[size:]
        return rows

    def close(self) -> None:
        self.closed = True


class FakeConnection:
    def __init__(self, router: Router, **kwargs: Any) -> None:
        self.router = router
        self.kwargs = kwargs
        self.closed = False

    def cursor(self) -> FakeCursor:
        return FakeCursor(self.router)

    def close(self) -> None:
        self.closed = True


class FakeRow(tuple):
    pass


class FakeDataFrame:
    def __init__(self, columns: list[str], rows: list[tuple]) -> None:
        self.columns = columns
        self._rows = rows
        self.limited_to: int | None = None

    def limit(self, n: int) -> "FakeDataFrame":
        df = FakeDataFrame(self.columns, self._rows[:n])
        df.limited_to = n
        return df

    def collect(self) -> list[FakeRow]:
        return [FakeRow(r) for r in self._rows]


class FakeCatalog:
    def __init__(self) -> None:
        self.current: str | None = None

    def setCurrentDatabase(self, name: str) -> None:  # noqa: N802 — pyspark API name
        self.current = name


class FakeSparkSession:
    def __init__(self, router: Router, url: str) -> None:
        self.router = router
        self.url = url
        self.catalog = FakeCatalog()
        self.stopped = False

    def sql(self, sql: str) -> FakeDataFrame:
        cols, rows = self.router.answer(sql)
        return FakeDataFrame(cols, list(rows))

    def stop(self) -> None:
        self.stopped = True
