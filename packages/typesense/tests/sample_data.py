"""Seed data for this package's tests: an outdoor-retail product catalog and
support articles, plus a deterministic local text embedding.

The embedding is a hashed bag-of-words: each lowercase token is hashed into
one of ``DIM`` buckets with a +/-1 sign, and the vector is L2-normalised. It
needs no model download, gives the same vector on every machine, and texts
that share words land close together — enough to test nearest-neighbour
search end to end against a real engine.

Test fixture only; never imported by the connector package.
"""

from __future__ import annotations

import hashlib
import math
import re

DIM = 64

_TOKEN = re.compile(r"[a-z0-9]+")


def embed(text: str, dim: int = DIM) -> list[float]:
    """Hashed bag-of-words vector for ``text`` (L2-normalised, ``dim`` floats)."""
    vec = [0.0] * dim
    for token in _TOKEN.findall(text.lower()):
        digest = hashlib.md5(token.encode("utf-8")).digest()
        bucket = int.from_bytes(digest[:4], "big") % dim
        sign = 1.0 if digest[4] & 1 else -1.0
        vec[bucket] += sign
    norm = math.sqrt(sum(v * v for v in vec))
    if norm == 0.0:
        return vec
    return [round(v / norm, 6) for v in vec]


def _p(pid, name, brand, category, price, rating, in_stock, qty, tags, created, desc):
    return {
        "id": pid, "name": name, "brand": brand, "category": category,
        "price": price, "rating": rating, "in_stock": in_stock,
        "stock_qty": qty, "tags": tags, "created_at": created,
        "description": desc,
    }


PRODUCTS: list[dict] = [
    _p("p01", "Summit 2 Ultralight Tent", "Ridgeline", "tents", 389.0, 4.7, True, 14,
       ["ultralight", "backpacking", "2-person"], "2025-03-02",
       "two person ultralight backpacking tent with aluminum poles and waterproof fly"),
    _p("p02", "Basecamp 4 Family Tent", "Ridgeline", "tents", 459.0, 4.4, True, 6,
       ["family", "car-camping", "4-person"], "2024-11-18",
       "roomy four person car camping tent with two doors and a waterproof rainfly"),
    _p("p03", "Bivy Storm Shelter", "Northpeak", "tents", 149.0, 4.1, False, 0,
       ["emergency", "ultralight", "1-person"], "2025-06-10",
       "one person bivy shelter for alpine storms waterproof and breathable"),
    _p("p04", "Arctic 0F Down Sleeping Bag", "Northpeak", "sleeping-bags", 529.0, 4.8, True, 9,
       ["down", "winter", "mummy"], "2024-10-01",
       "zero degree goose down mummy sleeping bag for winter camping"),
    _p("p05", "Trail 30F Synthetic Bag", "Ridgeline", "sleeping-bags", 129.0, 4.2, True, 31,
       ["synthetic", "3-season"], "2025-01-20",
       "thirty degree synthetic sleeping bag for three season backpacking"),
    _p("p06", "Featherlite Quilt", "Aerowild", "sleeping-bags", 289.0, 4.6, True, 12,
       ["down", "ultralight", "quilt"], "2025-04-14",
       "ultralight down quilt for warm weather backpacking"),
    _p("p07", "Ridge Runner Trail Shoe", "Aerowild", "footwear", 139.0, 4.5, True, 44,
       ["trail-running", "lightweight"], "2025-02-08",
       "lightweight trail running shoe with grippy lugs and a breathable mesh upper"),
    _p("p08", "Granite Mid GTX Boot", "Northpeak", "footwear", 219.0, 4.6, True, 22,
       ["hiking", "waterproof", "boot"], "2024-09-12",
       "waterproof mid hiking boot with ankle support for rocky trails"),
    _p("p09", "Canyon Sandal", "Saltflat", "footwear", 79.0, 3.9, True, 57,
       ["water", "sandal"], "2025-05-30",
       "quick drying river sandal for canyon hikes and water crossings"),
    _p("p10", "Stormshell Rain Jacket", "Aerowild", "apparel", 249.0, 4.5, True, 18,
       ["rain", "waterproof", "shell"], "2024-12-03",
       "three layer waterproof breathable rain jacket for wet hikes"),
    _p("p11", "Puffy Down Hoodie", "Northpeak", "apparel", 299.0, 4.7, False, 0,
       ["down", "insulation", "winter"], "2024-10-22",
       "warm down hoodie insulation layer for cold camp evenings"),
    _p("p12", "Merino Base Layer Crew", "Saltflat", "apparel", 89.0, 4.3, True, 63,
       ["merino", "base-layer"], "2025-01-05",
       "merino wool base layer crew that resists odor on multi day trips"),
    _p("p13", "Venture 65L Backpack", "Ridgeline", "packs", 279.0, 4.6, True, 15,
       ["backpacking", "65l", "frame"], "2024-08-19",
       "sixty five liter backpacking pack with adjustable frame and hip belt"),
    _p("p14", "Daytripper 22L Pack", "Aerowild", "packs", 99.0, 4.4, True, 40,
       ["daypack", "hiking"], "2025-03-27",
       "twenty two liter daypack for hiking with hydration sleeve"),
    _p("p15", "Hydration Bladder 3L", "Saltflat", "packs", 39.0, 4.0, True, 88,
       ["hydration", "water"], "2025-02-14",
       "three liter hydration bladder with quick disconnect hose"),
    _p("p16", "Pocket Rocket Stove", "Emberline", "cooking", 59.0, 4.7, True, 35,
       ["stove", "canister", "ultralight"], "2024-07-07",
       "compact canister stove that boils water fast for backpacking meals"),
    _p("p17", "Titanium Cook Pot 900ml", "Emberline", "cooking", 54.0, 4.5, True, 27,
       ["titanium", "pot", "ultralight"], "2025-04-01",
       "ultralight titanium cook pot that nests a fuel canister"),
    _p("p18", "Camp Kitchen Table", "Emberline", "cooking", 119.0, 4.1, True, 8,
       ["car-camping", "table"], "2024-06-15",
       "folding camp kitchen table with windscreen for car camping"),
    _p("p19", "Gravity Water Filter 4L", "Saltflat", "water", 109.0, 4.6, True, 21,
       ["filter", "water", "group"], "2025-05-11",
       "four liter gravity water filter for groups at camp"),
    _p("p20", "Squeeze Water Filter", "Saltflat", "water", 39.0, 4.4, True, 96,
       ["filter", "water", "ultralight"], "2024-05-20",
       "pocket squeeze water filter for clean drinking water on the trail"),
    _p("p21", "Headlamp 400", "Lumen Co", "lighting", 49.0, 4.3, True, 73,
       ["headlamp", "rechargeable"], "2025-01-29",
       "rechargeable four hundred lumen headlamp with red night mode"),
    _p("p22", "Lantern Duo", "Lumen Co", "lighting", 69.0, 4.0, False, 0,
       ["lantern", "car-camping"], "2024-09-30",
       "dimmable camp lantern with usb charging for car camping"),
    _p("p23", "Trekking Poles Carbon", "Aerowild", "accessories", 159.0, 4.5, True, 19,
       ["poles", "carbon", "ultralight"], "2025-06-02",
       "carbon trekking poles with cork grips that fold for travel"),
    _p("p24", "Bear Canister", "Northpeak", "accessories", 89.0, 4.2, True, 11,
       ["food-storage", "bear"], "2024-08-08",
       "hard sided bear canister for food storage in the backcountry"),
]


def _a(aid, title, topic, product_id, views, published, body):
    return {
        "id": aid, "title": title, "topic": topic, "product_id": product_id,
        "views": views, "published_at": published, "body": body,
    }


ARTICLES: list[dict] = [
    _a("a01", "How to seam seal your tent", "care", "p01", 1840, "2025-03-15",
       "seal the seams of a waterproof tent fly so rain stays out on wet nights"),
    _a("a02", "Choosing a sleeping bag temperature rating", "buying-guide", "p04", 3120, "2024-10-10",
       "pick a sleeping bag rating colder than the coldest night you expect while winter camping"),
    _a("a03", "Washing a down sleeping bag", "care", "p04", 990, "2025-01-08",
       "wash down sleeping bags and down jackets with down soap and dry with tennis balls"),
    _a("a04", "Breaking in new hiking boots", "fit", "p08", 2210, "2024-09-20",
       "wear new hiking boots on short walks before a long trip to avoid blisters"),
    _a("a05", "Trail shoe sizing guide", "fit", "p07", 1505, "2025-02-20",
       "size trail running shoes a half size up because feet swell on long runs"),
    _a("a06", "Reproofing a rain jacket", "care", "p10", 1270, "2024-12-15",
       "restore the water repellent coating of a waterproof rain jacket with a spray treatment"),
    _a("a07", "Fitting a backpacking pack", "fit", "p13", 2650, "2024-08-30",
       "adjust the torso length and hip belt so the pack weight rides on your hips"),
    _a("a08", "Canister stove won't light", "troubleshooting", "p16", 1780, "2024-07-20",
       "if a canister stove will not light check the fuel canister thread and clean the jet"),
    _a("a09", "Backflushing a water filter", "care", "p20", 1330, "2024-06-01",
       "backflush a squeeze water filter with clean water to restore flow"),
    _a("a10", "Headlamp battery not charging", "troubleshooting", "p21", 860, "2025-02-05",
       "if a rechargeable headlamp battery will not charge try another usb cable"),
    _a("a11", "Returns and warranty policy", "policy", None, 4020, "2024-05-01",
       "return unused gear within sixty days and get warranty repairs for defects"),
    _a("a12", "Storing food in bear country", "safety", "p24", 2480, "2024-08-12",
       "keep food in a bear canister away from your tent in the backcountry"),
]


def product_text(p: dict) -> str:
    """Text a product's embedding is computed from."""
    return f"{p['name']} {p['description']}"


def article_text(a: dict) -> str:
    """Text an article's embedding is computed from."""
    return f"{a['title']} {a['body']}"
