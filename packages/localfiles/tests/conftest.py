"""An outdoor-retail fixture folder in every supported file format."""

from __future__ import annotations

import json
import os

import pytest

PRODUCTS = [
    (1, "Alpine 2P Tent", "tents", 349.0),
    (2, "Ridge 40L Pack", "packs", 189.5),
    (3, "Trail Runner GTX", "footwear", 159.99),
    (4, "Down Sleeping Bag -7C", "sleeping", 279.0),
    (5, "Titanium Stove", "cooking", 89.0),
]
STORES = [(10, "Boulder", "west"), (11, "Portland", "west"), (12, "Burlington", "east")]
ORDERS = [  # order_id, store_id, product_id, qty, amount, region, year
    (1001, 10, 1, 1, 349.0, "west", 2024),
    (1002, 11, 2, 2, 379.0, "west", 2024),
    (1003, 12, 3, 1, 159.99, "east", 2024),
    (1004, 10, 5, 3, 267.0, "west", 2025),
    (1005, 12, 4, 1, 279.0, "east", 2025),
    (1006, 12, 1, 1, 349.0, "east", 2025),
]


def write_retail_folder(root) -> None:
    """Write the outdoor-retail dataset under ``root`` (a pathlib.Path)."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    root.mkdir(parents=True, exist_ok=True)
    with open(root / "products.csv", "w") as f:
        f.write("product_id,name,category,price\n")
        f.writelines(",".join(str(x) for x in p) + "\n" for p in PRODUCTS)
    with open(root / "stores.tsv", "w") as f:
        f.write("store_id\tcity\tregion\n")
        f.writelines("\t".join(str(x) for x in s) + "\n" for s in STORES)
    with open(root / "customers.json", "w") as f:
        json.dump([{"customer_id": i, "tier": t} for i, t in [(1, "gold"), (2, "basic")]], f)
    (root / "feedback").mkdir(exist_ok=True)
    with open(root / "feedback" / "reviews.jsonl", "w") as f:
        f.writelines(json.dumps({"product_id": pid, "stars": stars}) + "\n" for pid, stars in [(1, 5), (2, 4), (1, 3)])
    pq.write_table(
        pa.table({"product_id": [p[0] for p in PRODUCTS], "on_hand": [12, 30, 44, 7, 19]}),
        root / "inventory.parquet",
    )
    for region in ("west", "east"):
        for year in (2024, 2025):
            rows = [o for o in ORDERS if o[5] == region and o[6] == year]
            if not rows:
                continue
            d = root / "orders" / f"region={region}" / f"year={year}"
            d.mkdir(parents=True, exist_ok=True)
            pq.write_table(pa.table({
                "order_id": [r[0] for r in rows], "store_id": [r[1] for r in rows],
                "product_id": [r[2] for r in rows], "qty": [r[3] for r in rows],
                "amount": [r[4] for r in rows],
            }), d / "part-0.parquet")
    try:
        import openpyxl
    except ImportError:
        return
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Stores"
    ws.append(["store_id", "city", "region"])
    for s in STORES:
        ws.append(list(s))
    ws2 = wb.create_sheet("Staff")
    ws2.append(["name", "store_id"])
    ws2.append(["Ana", 10])
    ws2.append(["Ben", 12])
    wb.save(root / "planning.xlsx")
    (root / ".hidden.csv").write_text("x\n1\n")
    (root / "README.txt").write_text("not data")


@pytest.fixture()
def retail(tmp_path):
    """(root, outside_dir): a retail folder, and a sibling holding a secret."""
    root = tmp_path / "retail"
    write_retail_folder(root)
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret.csv").write_text("token\nhunter2\n")
    os.symlink(outside / "secret.csv", root / "linked_secret.csv")
    return root, outside
