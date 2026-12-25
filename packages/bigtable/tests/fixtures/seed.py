"""Seed the Bigtable emulator with outdoor-retail key-value data.

Tables (row keys designed for prefix/range reads):
- carts      ``store#<store>#cust#<nnnn>``   families: cart, meta
- sessions   ``sess#<yyyymmdd>#<nnnn>``      family:   s
- inventory  ``sku#<sku>#wh#<warehouse>``     family:   stock (qty as 8-byte counters)

Run: BIGTABLE_EMULATOR_HOST=127.0.0.1:48086 python seed.py
"""
from __future__ import annotations

import os

from google.cloud import bigtable
from google.cloud.bigtable import column_family

PROJECT, INSTANCE = "datalic-test", "retail"
STORES = ["denver", "boulder", "seattle"]
STATUSES = ["open", "open", "checked_out", "abandoned"]
SKUS = ["TENT-2P", "TENT-4P", "BAG-20F", "PACK-45L", "STOVE-MINI", "HEADLAMP"]
WAREHOUSES = ["wh-east", "wh-west"]


def main() -> None:
    os.environ.setdefault("BIGTABLE_EMULATOR_HOST", "127.0.0.1:48086")
    client = bigtable.Client(project=PROJECT, admin=True)
    inst = client.instance(INSTANCE)
    spec = {"carts": ["cart", "meta"], "sessions": ["s"], "inventory": ["stock"]}
    for name, fams in spec.items():
        t = inst.table(name)
        if t.exists():
            t.delete()
        t.create(column_families={f: column_family.MaxVersionsGCRule(1) for f in fams})
    carts = inst.table("carts")
    rows = []
    for i in range(1, 31):
        store = STORES[i % 3]
        r = carts.direct_row(f"store#{store}#cust#{i:04d}".encode())
        r.set_cell("cart", b"status", STATUSES[i % 4].encode())
        r.set_cell("cart", b"items", (i % 5 + 1).to_bytes(8, "big"))
        r.set_cell("cart", b"total", f"{(i % 5 + 1) * 24.5:.2f}".encode())
        r.set_cell("meta", b"channel", (b"web" if i % 2 else b"app"))
        rows.append(r)
    carts.mutate_rows(rows)
    sessions = inst.table("sessions")
    rows = []
    for i in range(1, 21):
        r = sessions.direct_row(f"sess#2026110{1 + i % 3}#{i:04d}".encode())
        r.set_cell("s", b"pages", str(i % 7 + 1).encode())
        r.set_cell("s", b"landing", ["/tents", "/packs", "/stoves"][i % 3].encode())
        rows.append(r)
    sessions.mutate_rows(rows)
    inv = inst.table("inventory")
    rows = []
    for si, sku in enumerate(SKUS):
        for wi, wh in enumerate(WAREHOUSES):
            r = inv.direct_row(f"sku#{sku}#wh#{wh}".encode())
            r.set_cell("stock", b"qty", (si * 10 + wi * 3 + 5).to_bytes(8, "big"))
            r.set_cell("stock", b"reorder_at", b"10")
            rows.append(r)
    inv.mutate_rows(rows)


if __name__ == "__main__":
    main()
