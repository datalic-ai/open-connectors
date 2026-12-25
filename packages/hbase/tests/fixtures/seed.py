"""Seed HBase (through Thrift) with outdoor-retail key-value data.

Tables (row keys designed for prefix/range reads):
- carts      ``store#<store>#cust#<nnnn>``   families: cart, meta
- sessions   ``sess#<yyyymmdd>#<nnnn>``      family:   s
- inventory  ``sku#<sku>#wh#<warehouse>``     family:   stock (qty as 8-byte counters)

Run: HBASE_THRIFT_PORT=59090 python seed.py
"""
from __future__ import annotations

import os

import happybase

STORES = ["denver", "boulder", "seattle"]
STATUSES = ["open", "open", "checked_out", "abandoned"]
SKUS = ["TENT-2P", "TENT-4P", "BAG-20F", "PACK-45L", "STOVE-MINI", "HEADLAMP"]
WAREHOUSES = ["wh-east", "wh-west"]


def main() -> None:
    conn = happybase.Connection(os.environ.get("HBASE_HOST", "127.0.0.1"), port=int(os.environ.get("HBASE_THRIFT_PORT", 59090)), timeout=60000)
    existing = {t.decode() for t in conn.tables()}
    spec = {"carts": ["cart", "meta"], "sessions": ["s"], "inventory": ["stock"]}
    for name, fams in spec.items():
        if name in existing:
            conn.delete_table(name, disable=True)
        conn.create_table(name, {f: {"max_versions": 1} for f in fams})
    with conn.table("carts").batch() as b:
        for i in range(1, 31):
            b.put(f"store#{STORES[i % 3]}#cust#{i:04d}".encode(), {
                b"cart:status": STATUSES[i % 4].encode(), b"cart:items": (i % 5 + 1).to_bytes(8, "big"),
                b"cart:total": f"{(i % 5 + 1) * 24.5:.2f}".encode(), b"meta:channel": b"web" if i % 2 else b"app"})
    with conn.table("sessions").batch() as b:
        for i in range(1, 21):
            b.put(f"sess#2026110{1 + i % 3}#{i:04d}".encode(), {
                b"s:pages": str(i % 7 + 1).encode(), b"s:landing": ["/tents", "/packs", "/stoves"][i % 3].encode()})
    with conn.table("inventory").batch() as b:
        for si, sku in enumerate(SKUS):
            for wi, wh in enumerate(WAREHOUSES):
                b.put(f"sku#{sku}#wh#{wh}".encode(), {b"stock:qty": (si * 10 + wi * 3 + 5).to_bytes(8, "big"), b"stock:reorder_at": b"10"})
    conn.close()


if __name__ == "__main__":
    main()
