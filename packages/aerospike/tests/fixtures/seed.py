"""Seed Aerospike CE with outdoor-retail key-value data in namespace ``test``.

Sets:
- carts      key ``cust-<nnnn>``   bins: store, status, items, total, channel
- sessions   key ``sess-<nnnn>``   bins: day, pages, landing
- inventory  key ``<sku>@<wh>``    bins: sku, warehouse, qty, reorder_at
Secondary indexes: carts.store (string), carts.items (numeric).

User keys are stored (POLICY_KEY_SEND) so reads return them.
Run: AEROSPIKE_PORT=53000 python seed.py
"""
from __future__ import annotations

import os
import time

import aerospike
from aerospike import exception as aex

NS = "test"
STORES = ["denver", "boulder", "seattle"]
STATUSES = ["open", "open", "checked_out", "abandoned"]
SKUS = ["TENT-2P", "TENT-4P", "BAG-20F", "PACK-45L", "STOVE-MINI", "HEADLAMP"]
WAREHOUSES = ["wh-east", "wh-west"]


def main() -> None:
    client = aerospike.client({"hosts": [(os.environ.get("AEROSPIKE_HOST", "127.0.0.1"), int(os.environ.get("AEROSPIKE_PORT", 53000)))]}).connect()
    for s in ("carts", "sessions", "inventory"):
        client.truncate(NS, s, 0)
    time.sleep(1)
    pol = {"key": aerospike.POLICY_KEY_SEND}
    for i in range(1, 31):
        client.put((NS, "carts", f"cust-{i:04d}"), {"store": STORES[i % 3], "status": STATUSES[i % 4], "items": i % 5 + 1,
                                                   "total": round((i % 5 + 1) * 24.5, 2), "channel": "web" if i % 2 else "app"}, policy=pol)
    for i in range(1, 21):
        client.put((NS, "sessions", f"sess-{i:04d}"), {"day": f"2026-11-0{1 + i % 3}", "pages": i % 7 + 1,
                                                      "landing": ["/tents", "/packs", "/stoves"][i % 3]}, policy=pol)
    for si, sku in enumerate(SKUS):
        for wi, wh in enumerate(WAREHOUSES):
            client.put((NS, "inventory", f"{sku}@{wh}"), {"sku": sku, "warehouse": wh, "qty": si * 10 + wi * 3 + 5, "reorder_at": 10}, policy=pol)
    for name, fn, b in (("carts_store", client.index_string_create, "store"), ("carts_items", client.index_integer_create, "items")):
        try:
            fn(NS, "carts", b, name)
        except aex.IndexFoundError:
            pass
    time.sleep(2)  # index build
    client.close()


if __name__ == "__main__":
    main()
