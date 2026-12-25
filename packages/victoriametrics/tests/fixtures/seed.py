"""Seed VictoriaMetrics with two hours of outdoor-retail warehouse sensor and API latency samples.

One sample per minute per series, imported with explicit timestamps through
``/api/v1/import/prometheus`` (the seed is the only writer; the connector never is).
"""
from __future__ import annotations

import math
import os
import sys
import time

import httpx

URL = os.environ.get("VICTORIAMETRICS_URL", "http://127.0.0.1:58428")

WAREHOUSES = {"dub-1": {"cold": (3.5, 81.0), "ambient": (17.2, 48.5), "dock": (11.8, 63.0)},
              "cork-2": {"cold": (4.1, 79.5), "ambient": (18.9, 45.0)},
              "gal-3": {"ambient": (16.4, 52.5)}}
ROUTES = {"/api/cart": (30, 0.12), "/api/checkout": (7, 0.48), "/api/inventory": (50, 0.07),
          "/api/session": (85, 0.03)}
BUCKETS = (0.05, 0.1, 0.25, 0.5, 1.0)
MINUTES = 120


def lines(now_ms: int) -> list[str]:
    """Text-format samples with millisecond timestamps."""
    out: list[str] = []
    for m in range(MINUTES):
        ts = now_ms - (MINUTES - 1 - m) * 60_000
        wave = math.sin(m / 10)
        for wh, zones in WAREHOUSES.items():
            for zone, (t, h) in zones.items():
                out.append(f'warehouse_temperature_celsius{{warehouse="{wh}",zone="{zone}"}} {round(t + 0.4 * wave, 2)} {ts}')
                out.append(f'warehouse_humidity_percent{{warehouse="{wh}",zone="{zone}"}} {round(h - 1.5 * wave, 2)} {ts}')
        for route, (per_min, typical) in ROUTES.items():
            n = per_min * (m + 1)
            errors = n // 50
            out.append(f'api_requests_total{{route="{route}",status="200"}} {n - errors} {ts}')
            out.append(f'api_requests_total{{route="{route}",status="500"}} {errors} {ts}')
            for b in BUCKETS:
                share = min(1.0, b / (typical * 2))
                out.append(f'api_request_duration_seconds_bucket{{route="{route}",le="{b}"}} {int(n * share)} {ts}')
            out.append(f'api_request_duration_seconds_bucket{{route="{route}",le="+Inf"}} {n} {ts}')
    return out


def main() -> int:
    """Wait for the server, import the seed, flush, and confirm it is queryable."""
    for _ in range(60):
        try:
            if httpx.get(f"{URL}/health", timeout=3).status_code == 200:
                break
        except httpx.HTTPError:
            pass
        time.sleep(1)
    else:
        return 1
    body = "\n".join(lines(int(time.time() * 1000) - 60_000)) + "\n"
    httpx.post(f"{URL}/api/v1/import/prometheus", content=body, timeout=30).raise_for_status()
    httpx.get(f"{URL}/internal/force_flush", timeout=30).raise_for_status()
    for _ in range(30):
        r = httpx.get(f"{URL}/api/v1/query", params={"query": "count(warehouse_temperature_celsius)"}, timeout=5)
        res = r.json()["data"]["result"]
        if res and res[0]["value"][1] == "6":
            return 0
        time.sleep(1)
    return 1


if __name__ == "__main__":
    sys.exit(main())
