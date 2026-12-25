"""Seed TDengine with outdoor-retail warehouse sensors, API latency and stock levels.

Creates database ``shop`` with super tables ``sensors`` (tags warehouse, zone)
and ``api_latency`` (tags route, method), a normal table ``stock_levels``, and a
read-only user ``datalic_ro`` (password ``ReadOnly_1``) granted READ on ``shop``.
"""
from __future__ import annotations

import math
import os
import sys
import time

import httpx

URL = os.environ.get("TDENGINE_URL", "http://127.0.0.1:56041")
AUTH = ("root", "taosdata")

WAREHOUSES = {"dub_1": {"cold": (3.5, 81.0), "ambient": (17.2, 48.5), "dock": (11.8, 63.0)},
              "cork_2": {"cold": (4.1, 79.5), "ambient": (18.9, 45.0)},
              "gal_3": {"ambient": (16.4, 52.5)}}
ROUTES = {"cart": ("/api/cart", "POST", 120.0), "checkout": ("/api/checkout", "POST", 480.0),
          "inventory": ("/api/inventory", "GET", 70.0), "session": ("/api/session", "GET", 30.0)}
SKUS = [("TENT-2P", 42), ("BOOT-HIKE-42", 118), ("JACKET-RAIN-M", 64), ("STOVE-CAMP", 17), ("PACK-40L", 33)]


def sql(text: str) -> dict:
    """Run one statement as root and raise on a TDengine error."""
    r = httpx.post(f"{URL}/rest/sql", content=text.encode(), auth=AUTH, timeout=30)
    body = r.json()
    if body.get("code", 0) != 0:
        raise RuntimeError(f"{text[:80]}: {body}")
    return body


def main() -> int:
    """Wait for the adapter, then (re)create and fill the ``shop`` database."""
    for _ in range(90):
        try:
            sql("SELECT SERVER_VERSION()")
            break
        except (httpx.HTTPError, RuntimeError, ValueError):
            time.sleep(1)
    else:
        return 1
    sql("DROP DATABASE IF EXISTS shop")
    # One vgroup: the single-node fixture runs with a small vnode budget.
    for _ in range(30):
        try:
            sql("CREATE DATABASE shop PRECISION 'ms' KEEP 3650 VGROUPS 1")
            break
        except RuntimeError:  # the dnode registers its vnode capacity a few seconds after start
            time.sleep(2)
    else:
        return 1
    sql("CREATE STABLE shop.sensors (ts TIMESTAMP, temperature FLOAT, humidity FLOAT) "
        "TAGS (warehouse VARCHAR(16), zone VARCHAR(16))")
    sql("CREATE STABLE shop.api_latency (ts TIMESTAMP, latency_ms DOUBLE, status INT) "
        "TAGS (route VARCHAR(32), method VARCHAR(8))")
    sql("CREATE TABLE shop.stock_levels (ts TIMESTAMP, sku VARCHAR(32), warehouse VARCHAR(16), on_hand INT)")
    now = int(time.time() * 1000) - 3600_000
    for wh, zones in WAREHOUSES.items():
        for zone, (t, h) in zones.items():
            vals = " ".join(f"({now + m * 60_000}, {round(t + 0.4 * math.sin(m / 10), 2)}, "
                            f"{round(h - 1.5 * math.sin(m / 10), 2)})" for m in range(60))
            sql(f"INSERT INTO shop.s_{wh}_{zone} USING shop.sensors TAGS ('{wh.replace('_', '-')}', '{zone}') VALUES {vals}")
    for key, (route, method, typical) in ROUTES.items():
        vals = " ".join(f"({now + i * 15_000}, {round(typical * (0.6 + (i * 37 % 100) / 100), 1)}, "
                        f"{500 if i % 50 == 7 else 200})" for i in range(240))
        sql(f"INSERT INTO shop.l_{key} USING shop.api_latency TAGS ('{route}', '{method}') VALUES {vals}")
    vals = " ".join(f"({now + i * 600_000 + j}, '{sku}', '{wh.replace('_', '-')}', {qty - i})"
                    for i in range(6) for j, (sku, qty) in enumerate(SKUS) for wh in ["dub_1"])
    sql(f"INSERT INTO shop.stock_levels VALUES {vals}")
    try:
        sql("DROP USER datalic_ro")
    except RuntimeError:
        pass  # first run: the user does not exist yet
    sql("CREATE USER datalic_ro PASS 'ReadOnly_1'")
    sql("GRANT READ ON shop.* TO datalic_ro")
    return 0


if __name__ == "__main__":
    sys.exit(main())
