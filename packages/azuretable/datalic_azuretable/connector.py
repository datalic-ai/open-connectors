"""Azure Table Storage connector — read-only entity reads with the datalic-db-core interface.

Key-value mapping onto the universal connector contract:

- ``list_tables``     -> tables of the storage account
- ``describe_table``  -> ``PartitionKey``, ``RowKey``, ``Timestamp`` plus
                         every property seen in a bounded sample
- ``read_rows``       -> entities in (PartitionKey, RowKey) order — the
                         service's own order; no offset, so the window up to
                         the page is read and sliced
- ``execute``         -> one JSON read request (point get / partition /
                         OData-filtered query / bounded list), validated by
                         :mod:`datalic_azuretable.read_guard`
- ``analyze_column``  -> a profile of one property over a bounded sample

Every driver call lives in :class:`AzureTableBackend`, so the connector logic
is unit-testable with a fake backend. azure-data-tables' sync client is used
in a worker thread.
"""
from __future__ import annotations

import asyncio
import datetime as _dt
import json
import logging
import time
import uuid
from typing import Any

from datalic_azuretable.read_guard import validate_read as _read_only_guard
from datalic_db_core import ColumnInfo, QueryResponse, SchemaResponse, normalize_type

from datalic_azuretable.authoring import AUTHORING_GUIDANCE
from datalic_azuretable.profile import profile_values
from datalic_azuretable.read_guard import AzureTableWriteRefused, ReadRequest, check_filter, validate_read

logger = logging.getLogger(__name__)

MAX_SCAN = 10000
DESCRIBE_SAMPLE = 200
ANALYZE_SAMPLE = 2000
SYSTEM_PROPERTIES = ("PartitionKey", "RowKey", "Timestamp")

#: Azurite's well-known development account (documented, not a secret).
_AZURITE_ACCOUNT = "devstoreaccount1"


def plain(value: Any) -> Any:
    """A JSON-friendly copy of an entity property value."""
    if hasattr(value, "edm_type") and hasattr(value, "value"):  # EntityProperty (Int64, typed values)
        value = value.value
    if value is None or isinstance(value, (str, bool, int, float)):
        return value
    if isinstance(value, _dt.datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=_dt.timezone.utc)
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    if isinstance(value, (bytes, bytearray)):
        return "0x" + bytes(value).hex()
    return str(value)


class AzureTableBackend:
    """The only place azure-data-tables is called."""

    def __init__(self, config: dict[str, Any]) -> None:
        self._config = config
        self._service: Any = None

    def _connect(self) -> Any:
        if self._service is not None:
            return self._service
        from azure.data.tables import TableServiceClient

        cs = self._config.get("connection_string")
        if cs:
            self._service = TableServiceClient.from_connection_string(cs)
            return self._service
        url = self._config.get("account_url") or f"https://{self._config['account_name']}.table.core.windows.net"
        if self._config.get("sas_token"):
            from azure.core.credentials import AzureSasCredential

            cred: Any = AzureSasCredential(self._config["sas_token"].lstrip("?"))
        elif self._config.get("account_key"):
            from azure.core.credentials import AzureNamedKeyCredential

            cred = AzureNamedKeyCredential(self._config["account_name"], self._config["account_key"])
        else:
            raise ValueError("Azure Table needs connection_string, sas_token or account_name + account_key")
        self._service = TableServiceClient(endpoint=url, credential=cred)
        return self._service

    def close(self) -> None:
        if self._service is not None:
            self._service.close()
        self._service = None

    def list_tables(self) -> list[str]:
        return sorted(t.name for t in self._connect().list_tables())

    def read(self, req: ReadRequest) -> list[dict[str, Any]]:
        from azure.core.exceptions import ResourceNotFoundError

        tc = self._connect().get_table_client(req.table)
        select = req.select or None
        if req.op == "get":
            try:
                ent = tc.get_entity(req.partition_key, req.row_key, select=select)
            except ResourceNotFoundError:
                return []
            return [_entity(ent)]
        if req.op == "partition":
            pages = tc.query_entities("PartitionKey eq @pk", parameters={"pk": req.partition_key}, select=select,
                                      results_per_page=min(req.limit, 1000))
        elif req.op == "query":
            if req.partition_key is not None:
                pages = tc.query_entities(f"PartitionKey eq @pk and ({req.filter})", parameters={"pk": req.partition_key},
                                          select=select, results_per_page=min(req.limit, 1000))
            else:
                pages = tc.query_entities(req.filter, select=select, results_per_page=min(req.limit, 1000))
        elif req.op == "list":
            pages = tc.list_entities(select=select, results_per_page=min(req.limit, 1000))
        else:
            raise ValueError(f"unknown read op: {req.op!r}")
        out = []
        for ent in pages:
            out.append(_entity(ent))
            if len(out) >= req.limit:
                break
        return out


def _entity(ent: Any) -> dict[str, Any]:
    row = dict(ent)
    meta = getattr(ent, "metadata", None) or {}
    if "Timestamp" not in row and meta.get("timestamp") is not None:
        row["Timestamp"] = meta["timestamp"]
    return row


def entity_row(ent: dict[str, Any]) -> dict[str, Any]:
    """One result row: system properties first, then the rest by name, all JSON-friendly."""
    row: dict[str, Any] = {k: plain(ent[k]) for k in SYSTEM_PROPERTIES if k in ent}
    for k in sorted(ent):
        if k not in row:
            row[k] = plain(ent[k])
    return row


def _prop_type(values: list[Any]) -> str:
    present = [v for v in values if v is not None]
    if not present:
        return "unknown"
    kinds = set()
    for v in present:
        if hasattr(v, "edm_type") and hasattr(v, "value"):
            v = v.value
        kinds.add(type(v).__name__ if not isinstance(v, _dt.datetime) else "datetime")
    if kinds <= {"bool"}:
        return "boolean"
    if kinds <= {"int"}:
        return "integer"
    if kinds <= {"int", "float"}:
        return "float"
    if kinds <= {"datetime"}:
        return "datetime"
    if kinds <= {"bytes"}:
        return "binary"
    return "string"


class AzureTableConnector:
    """Read-only Azure Table Storage driver (also Azurite and Cosmos DB Table API endpoints)."""

    database_type = "azuretable"
    #: This dialect's read guard; query text is checked with it before it reaches the connection.
    read_only_guard = staticmethod(_read_only_guard)
    OBJECT_REF_LEVELS = 1  # table (the account is the connection)
    authoring_guidance = AUTHORING_GUIDANCE

    def __init__(self, config: dict[str, Any], client: Any = None) -> None:
        self.config = dict(config)
        if client is None and not (self.config.get("connection_string") or self.config.get("account_name") or self.config.get("account_url")):
            raise ValueError("Azure Table needs connection_string, or account_name/account_url with a key or SAS token")
        self._backend = client if client is not None else AzureTableBackend(self.config)

    def _account(self) -> str:
        cs = self.config.get("connection_string") or ""
        for part in cs.split(";"):
            if part.startswith("AccountName="):
                return part.split("=", 1)[1]
        if "UseDevelopmentStorage=true" in cs:
            return _AZURITE_ACCOUNT
        return str(self.config.get("account_name") or "")

    # --- lifecycle -----------------------------------------------------------
    async def connect(self) -> None:
        connect = getattr(self._backend, "_connect", None)
        if connect is not None:
            await asyncio.to_thread(connect)

    async def disconnect(self) -> None:
        await asyncio.to_thread(self._backend.close)

    async def test_connection(self) -> bool:
        try:
            await self.list_tables()
            return True
        except Exception as e:  # noqa: BLE001 - a failed probe is the answer
            logger.warning("[azuretable] test_connection failed: %s", e, exc_info=True)
            return False

    async def get_version(self) -> str:
        return "Azure Table Storage"

    # --- catalog -------------------------------------------------------------
    async def list_tables(self, schema: str | None = None) -> list[dict[str, Any]]:
        """Tables as ``{name, schema, fully_qualified, type}`` (schema = storage account)."""
        acct = self._account()
        names = await asyncio.to_thread(self._backend.list_tables)
        return [{"name": n, "schema": acct, "fully_qualified": f"{acct}.{n}" if acct else n, "type": "TABLE"} for n in names]

    async def _read(self, req: ReadRequest) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        raw = await asyncio.to_thread(self._backend.read, req)
        return raw, [entity_row(e) for e in raw]

    async def describe_table(self, table: str, schema: str | None = None) -> SchemaResponse:
        """System properties plus every property seen in a bounded sample."""
        raw, rows = await self._read(validate_read({"table": table, "limit": DESCRIBE_SAMPLE}))
        cols = [
            ColumnInfo(name="PartitionKey", data_type=normalize_type("string"), native_type="Edm.String · partition key", primary_key=True, nullable=False),
            ColumnInfo(name="RowKey", data_type=normalize_type("string"), native_type="Edm.String · row key", primary_key=True, nullable=False),
            ColumnInfo(name="Timestamp", data_type=normalize_type("datetime"), native_type="Edm.DateTime · server-maintained"),
        ]
        for name in sorted({k for e in raw for k in e if k not in SYSTEM_PROPERTIES}):
            values = [e.get(name) for e in raw]
            cols.append(ColumnInfo(name=name, data_type=normalize_type(_prop_type(values)), native_type="property",
                                   sample_values=[r.get(name) for r in rows if r.get(name) is not None][:3]))
        return SchemaResponse(name=table, database_type=self.database_type, columns=cols, row_count=None, table_type="TABLE")

    async def introspect_scope(self) -> dict:
        names = await asyncio.to_thread(self._backend.list_tables)
        acct = self._account()
        return {"databases": [{"name": acct, "schema_count": 1, "table_count": len(names)}],
                "objects": [{"database": acct, "schema": None, "name": n, "object_type": "table",
                             "is_writable_target": False, "is_federation_route": False} for n in names]}

    # --- reads ---------------------------------------------------------------
    def _response(self, rows: list[dict[str, Any]], query: str, start: float, truncated: bool = False) -> QueryResponse:
        cols: list[str] = []
        for r in rows:
            for c in r:
                if c not in cols:
                    cols.append(c)
        return QueryResponse(columns=cols, rows=rows, row_count=len(rows), execution_time_ms=int((time.perf_counter() - start) * 1000),
                             database_type=self.database_type, query=query, query_type="odata", truncated=truncated)

    async def execute(self, query: str | dict | list, max_rows: int = 1000, timeout_seconds: int | None = None, **_: Any) -> QueryResponse:
        """Run one JSON read request; entity writes and table admin are refused."""
        if isinstance(query, list):
            raise AzureTableWriteRefused("Run one read request at a time")
        req = validate_read(query, default_limit=min(max_rows, 100))
        want = min(req.limit, max_rows)
        if req.op != "get":
            req.limit = want + 1
        start = time.perf_counter()
        _, rows = await self._read(req)
        shown = query if isinstance(query, str) else json.dumps(query, sort_keys=True)
        return self._response(rows[:want], shown, start, truncated=len(rows) > want)

    execute_query = execute

    async def sample(self, table: str, limit: int = 5) -> QueryResponse:
        return await self.read_rows(table, limit)

    async def read_rows(self, table: str, limit: int, offset: int = 0, order_by: str | None = None, order_dir: str = "asc") -> QueryResponse:
        """Entities in (PartitionKey, RowKey) order; no offset, so the window up to the page is read and sliced."""
        if order_by and order_by not in ("PartitionKey",):
            raise ValueError("Azure Table returns entities in PartitionKey, RowKey order only")
        if order_dir.lower() != "asc":
            raise ValueError("Azure Table returns entities ascending only")
        if offset + limit > MAX_SCAN:
            raise ValueError(f"Azure Table pages are read from the first entity; stay within the first {MAX_SCAN}")
        start = time.perf_counter()
        _, rows = await self._read(validate_read({"table": table, "limit": max(1, offset + limit)}))
        return self._response(rows[offset:offset + limit], f'{{"table": "{table}", "limit": {offset + limit}}}', start)

    async def analyze_column(self, table: str, column: str, where_clause: str | None = None, top_n: int = 10,
                             schema: str | None = None) -> dict[str, Any]:
        """Profile one property over a bounded sample.

        ``where_clause`` is an OData filter (checked by the read guard).
        ``schema`` is accepted for the shared call shape and ignored (the
        storage account is the connection).
        """
        if not isinstance(column, str) or not column:
            raise ValueError(f"invalid column name: {column!r}")
        body: dict[str, Any] = {"table": table, "limit": ANALYZE_SAMPLE}
        if where_clause:
            body["filter"] = check_filter(where_clause)
        _, rows = await self._read(validate_read(body))
        env = profile_values([r.get(column) for r in rows], top_n, sampled=True,
                             schema_type="system" if column in SYSTEM_PROPERTIES else "property")
        env["sample_limit"] = ANALYZE_SAMPLE
        return env


__all__ = ["AzureTableBackend", "AzureTableConnector", "entity_row", "plain"]
