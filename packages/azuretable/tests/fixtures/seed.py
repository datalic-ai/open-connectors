"""Seed Azurite with outdoor-retail key-value data.

Tables:
- carts      PartitionKey = store, RowKey = ``cust-<nnnn>``; Status, Items, Total, Channel, Opened
- sessions   PartitionKey = day (``2026-11-0d``), RowKey = ``sess-<nnnn>``; Pages, Landing
- inventory  PartitionKey = sku, RowKey = warehouse; Qty, ReorderAt

Run: AZURITE_TABLE_PORT=50002 python seed.py
"""
from __future__ import annotations

import datetime as dt
import os

from azure.data.tables import TableServiceClient

# Azurite's documented development account key — public, not a secret.
DEV_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
STORES = ["denver", "boulder", "seattle"]
STATUSES = ["open", "open", "checked_out", "abandoned"]
SKUS = ["TENT-2P", "TENT-4P", "BAG-20F", "PACK-45L", "STOVE-MINI", "HEADLAMP"]
WAREHOUSES = ["wh-east", "wh-west"]


def connection_string() -> str:
    port = os.environ.get("AZURITE_TABLE_PORT", "50002")
    return (f"DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;AccountKey={DEV_KEY};"
            f"TableEndpoint=http://127.0.0.1:{port}/devstoreaccount1;")


def main() -> None:
    svc = TableServiceClient.from_connection_string(connection_string())
    for name in ("carts", "sessions", "inventory"):
        svc.delete_table(name)
        svc.create_table(name)
    carts = svc.get_table_client("carts")
    for i in range(1, 31):
        carts.create_entity({"PartitionKey": STORES[i % 3], "RowKey": f"cust-{i:04d}", "Status": STATUSES[i % 4],
                             "Items": i % 5 + 1, "Total": round((i % 5 + 1) * 24.5, 2), "Channel": "web" if i % 2 else "app",
                             "Opened": dt.datetime(2026, 11, 1 + i % 3, 9 + i % 8, tzinfo=dt.timezone.utc)})
    sessions = svc.get_table_client("sessions")
    for i in range(1, 21):
        sessions.create_entity({"PartitionKey": f"2026-11-0{1 + i % 3}", "RowKey": f"sess-{i:04d}", "Pages": i % 7 + 1,
                                "Landing": ["/tents", "/packs", "/stoves"][i % 3]})
    inv = svc.get_table_client("inventory")
    for si, sku in enumerate(SKUS):
        for wi, wh in enumerate(WAREHOUSES):
            inv.create_entity({"PartitionKey": sku, "RowKey": wh, "Qty": si * 10 + wi * 3 + 5, "ReorderAt": 10})


if __name__ == "__main__":
    main()
