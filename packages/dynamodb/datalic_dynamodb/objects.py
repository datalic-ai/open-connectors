"""DynamoDB object catalog — the `SupportsObjectList` impl for DynamoDB.

DynamoDB is a wide-column / key-value store with no relational schema,
views, functions, or sequences. Its real object taxonomy is tables and the
sub-objects that hang off a table: global secondary indexes (GSI), local
secondary indexes (LSI), and the change-data stream. So this connector
declares exactly those four categories — the UI renders them verbatim, the
same way it renders Postgres's relational taxonomy or Mongo's collections.

GSIs, LSIs and the stream are all per-table objects: there is no
account-wide index list. So those three categories require a ``namespace``
that names the owning table; passing ``namespace=None`` for them raises
``ValueError`` rather than scanning every table. ``tables`` ignores the
namespace and lists every table in the region/account.

All native boto3 calls live here, never in the cross-dialect engine.
An unknown category passed to :meth:`list_objects` raises ``ValueError`` rather than returning a misleading empty list.

Object DDL: only ``tables`` carries a definition — a DynamoDB table's
``describe_table`` result rendered as pretty JSON (key schema, attribute
definitions, GSIs/LSIs, billing mode, throughput). GSIs/LSIs/streams are
sub-objects of a table and surface inside that JSON, so they declare no DDL
of their own.

Object search is intentionally NOT implemented for DynamoDB. The only
account-wide name catalog the service exposes is ``ListTables`` — there is no
server-side index/attribute name search and no cheap cross-table substring
scan. So this connector deliberately omits ``SupportsObjectSearch``; the UI
degrades to client-side filtering of the already-loaded object tree (the
documented fallback when a connector lacks that capability).
"""

from __future__ import annotations

import json

from datalic_db_core import DbObject, ObjectCategory


# Ordered as the navigator tree should render them. ``tables`` is the only
# top-level (account/region-wide) category; the other three are per-table and
# require the owning table as the ``namespace`` argument.
_CATEGORIES: list[ObjectCategory] = [
    ObjectCategory("tables", "Tables", "table", has_ddl=True, has_children=True, native_term="TABLE"),
    ObjectCategory("gsis", "Global secondary indexes", "list-tree", has_ddl=False, has_children=False, native_term="GSI"),
    ObjectCategory("lsis", "Local secondary indexes", "list-tree", has_ddl=False, has_children=False, native_term="LSI"),
    ObjectCategory("streams", "Streams", "activity", has_ddl=False, has_children=False, native_term="STREAM"),
]

_CATEGORY_KEYS = frozenset(c.key for c in _CATEGORIES)


class DynamoDBObjectListMixin:
    """Implements ``SupportsObjectList`` for DynamoDB.

    Relies on the host connector providing ``self._client`` (an aioboto3
    DynamoDB client) and ``self.connect()``, exactly like the other mixins.
    """

    async def list_object_categories(self) -> list[ObjectCategory]:
        return list(_CATEGORIES)

    async def list_objects(
        self, category: str, namespace: str | None = None
    ) -> list[DbObject]:
        if category not in _CATEGORY_KEYS:
            raise ValueError(f"unknown object category: {category}")

        await self.connect()

        if category == "tables":
            names: list[str] = []
            last_key = None
            while True:
                kwargs: dict = {}
                if last_key:
                    kwargs["ExclusiveStartTableName"] = last_key
                resp = await self._client.list_tables(**kwargs)
                names.extend(resp.get("TableNames", []))
                last_key = resp.get("LastEvaluatedTableName")
                if not last_key:
                    break
            return [
                DbObject(n, "tables", native_type="TABLE")
                for n in sorted(names)
            ]

        # GSIs, LSIs and the stream all live on a specific table — there is no
        # account-wide list, so the caller must name the owning table.
        if namespace is None:
            if category == "gsis":
                raise ValueError("gsis require a table namespace")
            if category == "lsis":
                raise ValueError("lsis require a table namespace")
            # streams
            raise ValueError("streams require a table namespace")

        resp = await self._client.describe_table(TableName=namespace)
        table = resp.get("Table", {})

        if category == "gsis":
            out: list[DbObject] = []
            for idx in table.get("GlobalSecondaryIndexes", []):
                key_schema = [
                    {"name": k.get("AttributeName"), "type": k.get("KeyType")}
                    for k in idx.get("KeySchema", [])
                ]
                out.append(DbObject(
                    idx["IndexName"], "gsis", namespace=namespace,
                    native_type="GSI", meta={"key_schema": key_schema},
                ))
            return out

        if category == "lsis":
            out = []
            for idx in table.get("LocalSecondaryIndexes", []):
                key_schema = [
                    {"name": k.get("AttributeName"), "type": k.get("KeyType")}
                    for k in idx.get("KeySchema", [])
                ]
                out.append(DbObject(
                    idx["IndexName"], "lsis", namespace=namespace,
                    native_type="LSI", meta={"key_schema": key_schema},
                ))
            return out

        if category == "streams":
            # A table has at most one stream. Emit it only when streaming is
            # enabled (StreamSpecification.StreamEnabled) and an ARN exists.
            spec = table.get("StreamSpecification") or {}
            arn = table.get("LatestStreamArn")
            if spec.get("StreamEnabled") and arn:
                view_type = spec.get("StreamViewType")
                return [DbObject(
                    f"{namespace} stream", "streams", namespace=namespace,
                    native_type="STREAM",
                    meta={"arn": arn, "view_type": view_type},
                )]
            return []

        # Every key in _CATEGORY_KEYS is handled above; reaching here means a
        # category was added to the list without a branch — fail loudly.
        raise ValueError(f"unhandled object category: {category}")


# Categories whose definition get_object_ddl can render. Only ``tables`` has a
# standalone definition; GSIs/LSIs/streams are sub-objects that appear inside
# the table's JSON, so their ObjectCategory.has_ddl is False to match.
_DDL_CATEGORIES = frozenset({"tables"})


class DynamoDBObjectDDLMixin:
    """Implements ``SupportsObjectDDL`` for DynamoDB.

    DynamoDB has no CREATE statement language — a table's "definition" is its
    ``describe_table`` shape: key schema, attribute definitions, secondary
    indexes (GSI/LSI), billing mode, and provisioned throughput. So the DDL we
    render is that shape as pretty JSON, the same text you'd hand to
    ``create-table``'s ``--cli-input-json``. All native boto3 calls live here,
    never in the cross-dialect engine. Relies on the host connector
    providing ``self._client`` and ``self.connect()`` like the sibling mixins.

    There is no ``search_objects`` companion: DynamoDB exposes no server-side
    name catalog beyond ``ListTables``, so object search is omitted and the UI
    falls back to client-side tree filtering.
    """

    async def get_object_ddl(
        self, name: str, category: str, namespace: str | None = None
    ) -> str:
        # Reject non-DDL/unknown categories before any client call.
        if category not in _DDL_CATEGORIES:
            raise ValueError(f"no DDL for object category: {category}")

        await self.connect()

        try:
            resp = await self._client.describe_table(TableName=name)
        except Exception as e:
            # ResourceNotFoundException (and any other describe failure) means
            # there is no definition to render — surface it as a ValueError so
            # the browser shows a clear "not found" rather than a stack trace.
            raise ValueError(f"table not found: {name}") from e

        table = resp.get("Table")
        if not table:
            raise ValueError(f"table not found: {name}")

        # Project the table description down to the definition-relevant fields,
        # dropping live-state noise (status, sizes, timestamps, ARNs, counts)
        # that isn't part of the table's *definition*.
        definition: dict = {"TableName": table.get("TableName", name)}
        if table.get("KeySchema"):
            definition["KeySchema"] = table["KeySchema"]
        if table.get("AttributeDefinitions"):
            definition["AttributeDefinitions"] = table["AttributeDefinitions"]

        billing = (table.get("BillingModeSummary") or {}).get("BillingMode")
        if billing:
            definition["BillingMode"] = billing

        prov = table.get("ProvisionedThroughput") or {}
        read_cap = prov.get("ReadCapacityUnits")
        write_cap = prov.get("WriteCapacityUnits")
        if read_cap or write_cap:
            definition["ProvisionedThroughput"] = {
                "ReadCapacityUnits": read_cap or 0,
                "WriteCapacityUnits": write_cap or 0,
            }

        gsis = [_index_definition(idx) for idx in table.get("GlobalSecondaryIndexes", [])]
        if gsis:
            definition["GlobalSecondaryIndexes"] = gsis

        lsis = [_index_definition(idx) for idx in table.get("LocalSecondaryIndexes", [])]
        if lsis:
            definition["LocalSecondaryIndexes"] = lsis

        stream_spec = table.get("StreamSpecification")
        if stream_spec:
            definition["StreamSpecification"] = stream_spec

        sse = table.get("SSEDescription")
        if sse:
            definition["SSEDescription"] = sse

        return json.dumps(definition, indent=2, default=str)


def _index_definition(idx: dict) -> dict:
    """Project a GSI/LSI description down to its definition fields.

    Drops live-state fields (status, item/size counts) that DescribeTable
    returns but that aren't part of the index's definition.
    """
    out: dict = {"IndexName": idx.get("IndexName")}
    if idx.get("KeySchema"):
        out["KeySchema"] = idx["KeySchema"]
    if idx.get("Projection"):
        out["Projection"] = idx["Projection"]
    prov = idx.get("ProvisionedThroughput") or {}
    read_cap = prov.get("ReadCapacityUnits")
    write_cap = prov.get("WriteCapacityUnits")
    if read_cap or write_cap:
        out["ProvisionedThroughput"] = {
            "ReadCapacityUnits": read_cap or 0,
            "WriteCapacityUnits": write_cap or 0,
        }
    return out
