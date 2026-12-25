"""Seed the Pushgateway with outdoor-retail warehouse sensor and API latency metrics.

Run after ``docker compose up``; Prometheus reads it every 2 s.
"""
from __future__ import annotations

import os
import sys
import time

import httpx

GATEWAY = os.environ.get("PUSHGATEWAY_URL", "http://127.0.0.1:59091")
PROM = os.environ.get("PROMETHEUS_URL", "http://127.0.0.1:59090")

WAREHOUSES = {"dub-1": {"cold": (3.5, 81.0), "ambient": (17.2, 48.5), "dock": (11.8, 63.0)},
              "cork-2": {"cold": (4.1, 79.5), "ambient": (18.9, 45.0)},
              "gal-3": {"ambient": (16.4, 52.5)}}
ROUTES = {"/api/cart": (1840, 0.12), "/api/checkout": (412, 0.48), "/api/inventory": (2960, 0.07),
          "/api/session": (5120, 0.03)}
BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0)


def body() -> str:
    """The seed in Prometheus text exposition format."""
    out = ["# TYPE warehouse_temperature_celsius gauge", "# TYPE warehouse_humidity_percent gauge"]
    for wh, zones in WAREHOUSES.items():
        for zone, (t, h) in zones.items():
            out.append(f'warehouse_temperature_celsius{{warehouse="{wh}",zone="{zone}"}} {t}')
            out.append(f'warehouse_humidity_percent{{warehouse="{wh}",zone="{zone}"}} {h}')
    out += ["# TYPE api_requests_total counter", "# TYPE api_request_duration_seconds histogram"]
    for route, (n, typical) in ROUTES.items():
        errors = n // 50
        out.append(f'api_requests_total{{route="{route}",status="200"}} {n - errors}')
        out.append(f'api_requests_total{{route="{route}",status="500"}} {errors}')
        acc = 0
        for b in BUCKETS:
            share = min(1.0, b / (typical * 2)) if b < typical * 2 else 1.0
            acc = max(acc, int(n * share))
            out.append(f'api_request_duration_seconds_bucket{{route="{route}",le="{b}"}} {acc}')
        out.append(f'api_request_duration_seconds_bucket{{route="{route}",le="+Inf"}} {n}')
        out.append(f'api_request_duration_seconds_sum{{route="{route}"}} {round(n * typical, 3)}')
        out.append(f'api_request_duration_seconds_count{{route="{route}"}} {n}')
    return "\n".join(out) + "\n"


def main() -> int:
    """Push the seed and wait until Prometheus has scraped it."""
    for _ in range(60):
        try:
            httpx.put(f"{GATEWAY}/metrics/job/outdoor_retail", content=body(), timeout=5).raise_for_status()
            break
        except httpx.HTTPError:
            time.sleep(1)
    else:
        return 1
    for _ in range(60):
        try:
            r = httpx.get(f"{PROM}/api/v1/query", params={"query": "count(warehouse_temperature_celsius)"}, timeout=5)
            res = r.json()["data"]["result"]
            if res and res[0]["value"][1] == "6":
                return 0
        except (httpx.HTTPError, KeyError, ValueError):
            pass
        time.sleep(1)
    return 1


if __name__ == "__main__":
    sys.exit(main())
