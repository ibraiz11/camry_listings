#!/usr/bin/env python3
"""
Scrape used Toyota Camry listings from car DEALERSHIPS across the entire
Dallas-Fort Worth (DFW) metroplex into a Polars DataFrame, supplemented by
cars.com and craigslist. Dealership inventory is the PRIMARY goal.

Sibling of ../mazda3_listings/scrape.py and ../civic_listings/scrape.py --
reuses the LATEST working techniques from mazda3_listings/scrape.py:

    1. Dealer.com / Cox -- the CURRENT widget feed:
         GET {host}{inventoryApiURL}?make=Toyota&model=Camry&pageSize=100&start=N
       where inventoryApiURL (e.g. "/apis/widget/INVENTORY_LISTING_DEFAULT_AUTO_USED
       :inventory-data-bus1/getInventory") is scraped from the SRP HTML.
       (The old POST /api/widget/ws-inv-data/getInventory is RETIRED.)
       Rich per-vehicle data: trim, normalEngine ("3.5L V-6" / "2.5L i-4"),
       normalDriveLine (FWD), normalTransmission, fuelType ("Hybrid"/"Gasoline"),
       odometer, pricing.retailPrice, exteriorColor, bodyStyle, vin.
       MOST DFW Toyota franchises run on this platform.

    2. CarMax -- the semi-public JSON search API:
         GET https://www.carmax.com/cars/api/search/run
             ?uri=/cars/toyota/camry&zipCode=75201&radius=radius-50&skip=N&take=24
       The /cars/toyota/camry facet path returns BOTH "Camry" and "Camry Hybrid"
       models, already distance-filtered (radius-50 keeps DFW-local stock).
       CarMax has multiple DFW stores and carries lots of Camrys.

    3. DealerInspire / Algolia -- many DI dealers embed appId+searchKey+index in
       static HTML and can be queried via the Algolia REST API directly (proven
       on the Mazda DI stores). The DFW *Toyota* DI stores (Irving, Rockwall),
       however, sit behind an Akamai/Imperva edge that serves a 403 block page
       for every request (HTML body ~237 KB block page). Logged + skipped.

    4. cars.com -- curl_cffi TLS impersonation with ROTATING browser profiles +
       jittered backoff (cars.com intermittently 403s a fixed fingerprint).
       Centered on Dallas (75201) with a 50 mi radius to blanket the metro;
       region enforced CLIENT-SIDE (cars.com ignores its own distance param and
       pads with ship-to-you cars -- those are dropped).

    5. craigslist Dallas -- static-HTML index, supplemental.

Skipped (documented blockers, see civic README): autotrader (Akamai),
cargurus (DataDome), edmunds (403). DFW Toyota DealerInspire stores and
AutoNation USA / autonation.com are Akamai-403 (logged per source, never crash).

Schema is IDENTICAL to the two sibling projects so the three can be concatenated.
Deduped by VIN (case-insensitive; fallback source+listing_id).

Run:
    /Users/ibraizqazi/RustWorks/civic_listings/.venv/bin/python scrape.py

Idempotent: overwrites listings.parquet / listings.csv on each run.
"""

from __future__ import annotations

import html
import json
import os
import random
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Iterable
from urllib.parse import quote

import polars as pl
from curl_cffi import requests as cf
from selectolax.parser import HTMLParser

# ----------------------------------------------------------------------------
# Config
# ----------------------------------------------------------------------------
ZIP_CENTER = "75201"  # downtown Dallas -- centers the DFW metro
RADIUS_MI = 50  # wide enough to blanket the whole metroplex
MAKE = "Toyota"
MODEL = "Camry"
# Year: NO hard filter -- dealership used inventory is naturally recent/bounded.
# cars.com is the only potentially-unbounded source, so it is page-capped.

POLITE_DELAY_S = 1.2
MAX_PAGES = 25  # generous; dealer feeds are per-store bounded
CARS_MAX_PAGES = 20  # cap cars.com only (it can flood)
MAX_RETRIES = 6
RETRY_BACKOFF_S = 3.0
REQUEST_TIMEOUT_S = 30

# Concurrency: every dealer/source is a distinct host, so fanning out across a
# thread pool is both fast and polite (no single host is hammered -- per-host
# pagination still sleeps POLITE_DELAY_S). curl_cffi uses a fresh session per
# task, so threads don't share connection state.
MAX_WORKERS = 14
# Per-attempt timeout for a dealer SRP fetch: a Dealer.com store that doesn't
# answer fast is bot-walling, so cap it short instead of hanging the whole pool.
DEALER_SRP_TIMEOUT = 12
# Known non-Dealer.com platforms are fast-failed (1 attempt) instead of burning
# ~18s/site on the full retry+backoff ladder before the inevitable block.
DEALERCOM_ATTEMPTS = 4
FASTFAIL_ATTEMPTS = 1

# Rotated across retries: a fixed fingerprint + cadence gets 403-streaked.
IMPERSONATE_PROFILES = [
    "chrome136",
    "chrome142",
    "chrome131",
    "firefox144",
    "safari184",
    "chrome120",
]

UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36"
)

HERE = os.path.dirname(os.path.abspath(__file__))
OUT_PARQUET = os.path.join(HERE, "listings.parquet")
OUT_CSV = os.path.join(HERE, "listings.csv")

SCRAPED_AT = datetime.now(timezone.utc).replace(microsecond=0)

# DFW metro cities we keep for the client-side region gate (lower-cased).
DFW_CITIES = {
    "dallas",
    "fort worth",
    "ft worth",
    "ft. worth",
    "plano",
    "irving",
    "arlington",
    "mckinney",
    "frisco",
    "richardson",
    "grapevine",
    "lewisville",
    "rockwall",
    "denton",
    "garland",
    "mesquite",
    "carrollton",
    "allen",
    "flower mound",
    "grand prairie",
    "euless",
    "bedford",
    "hurst",
    "coppell",
    "addison",
    "the colony",
    "little elm",
    "prosper",
    "wylie",
    "sachse",
    "murphy",
    "rowlett",
    "farmers branch",
    "highland park",
    "university park",
    "duncanville",
    "desoto",
    "cedar hill",
    "lancaster",
    "balch springs",
    "mansfield",
    "keller",
    "southlake",
    "colleyville",
    "north richland hills",
    "haltom city",
    "watauga",
    "saginaw",
    "benbrook",
    "burleson",
    "crowley",
    "white settlement",
    "river oaks",
    "kennedale",
    "forney",
    "terrell",
    "kaufman",
    "greenville",
    "anna",
    "melissa",
    "celina",
    "fairview",
    "lucas",
    "parker",
    "wylie",
    "lake dallas",
    "corinth",
    "highland village",
    "argyle",
    "aubrey",
    "pilot point",
    "sanger",
    "krum",
    "ponder",
}


# ----------------------------------------------------------------------------
# Data model (schema identical to the sibling projects)
# ----------------------------------------------------------------------------
@dataclass
class Listing:
    source: str
    listing_id: str
    url: str
    year: int | None
    make: str
    model: str
    trim: str
    engine: str | None  # nullable -- leave null if a source doesn't give it
    mileage: int | None
    price: float | None
    dealer_name: str | None
    city: str
    state: str
    zip: str | None
    vin: str | None
    exterior_color: str | None
    transmission: str | None
    scraped_at: datetime = field(default_factory=lambda: SCRAPED_AT)


# Side-channel (NOT part of the schema): body style + powertrain class per
# listing, for the report's breakdowns. Keyed by VIN (upper) else source|id.
BODY_STYLE: dict[str, str] = {}
POWERTRAIN: dict[str, str] = {}


def _keys(l: "Listing") -> list[str]:
    ks = [f"{l.source}|{l.listing_id}"]
    if l.vin:
        ks.append(l.vin.upper())
    return ks


def note_body_style(l: "Listing", body: str | None) -> None:
    if not body:
        return
    b = body.strip().lower()
    if "hatch" in b:
        norm = "Hatchback"
    elif "sedan" in b or "4dr car" in b or "4 dr car" in b:
        norm = "Sedan"
    else:
        norm = body.strip()
    for k in _keys(l):
        BODY_STYLE[k] = norm


def note_powertrain(
    l: "Listing", engine: str | None, fuel: str | None, trim: str | None
) -> None:
    """Classify into I4 / V6 / Hybrid for the report (best-effort, never guesses
    into the `engine` schema column)."""
    eng = (engine or "").lower()
    fl = (fuel or "").lower()
    tr = (trim or "").lower()
    cls = None
    if "hybrid" in fl or "hybrid" in eng or "hybrid" in tr:
        cls = "Hybrid"
    elif "v-6" in eng or "v6" in eng or "3.5" in eng or " v6" in tr or "trd v6" in tr:
        cls = "V6 (3.5L)"
    elif "i-4" in eng or "i4" in eng or "2.5" in eng or "l4" in eng or "4 cyl" in eng:
        cls = "I4 (2.5L)"
    if cls is None:
        return
    for k in _keys(l):
        POWERTRAIN[k] = cls


def lookup(
    d: dict[str, str], source: str, listing_id: str, vin: str | None
) -> str | None:
    if vin and vin.upper() in d:
        return d[vin.upper()]
    return d.get(f"{source}|{listing_id}")


# ----------------------------------------------------------------------------
# Helpers
# ----------------------------------------------------------------------------
def log(msg: str) -> None:
    print(f"[{datetime.now().strftime('%H:%M:%S')}] {msg}", flush=True)


def polite_sleep() -> None:
    time.sleep(POLITE_DELAY_S)


def parse_int(s) -> int | None:
    if s is None:
        return None
    if isinstance(s, (int, float)):
        return int(s)
    digits = re.sub(r"[^\d]", "", str(s))
    return int(digits) if digits else None


def parse_price(s) -> float | None:
    """Parse a price; 0 / negative means 'call for price' -> null."""
    v = parse_int(s)
    if v is None or v <= 0:
        return None
    return float(v)


def is_camry_model(model_str: str | None) -> bool:
    """True for 'Camry', 'Camry Hybrid', 'Camry SE', 'Camry XSE V6'...
    False for non-Camry."""
    if not model_str:
        return False
    norm = model_str.strip().lower()
    return norm.startswith("camry") or norm == "camry"


def drivetrain_abbrev(s: str | None) -> str | None:
    if not s:
        return None
    low = s.lower()
    if "all" in low or low == "awd" or "4wd" in low or "four" in low:
        return "AWD"
    if "front" in low or low == "fwd":
        return "FWD"
    if "rear" in low or low == "rwd":
        return "RWD"
    return s.strip() or None


def combine_transmission(trans: str | None, drivetrain: str | None) -> str | None:
    """Per spec: note FWD/AWD by appending to the transmission string,
    e.g. 'Automatic FWD'; if only drivetrain is known, store just 'FWD'."""
    parts = [
        p.strip() for p in (trans, drivetrain_abbrev(drivetrain)) if p and p.strip()
    ]
    return " ".join(parts) if parts else None


def normalize_engine(raw: str | None) -> str | None:
    """Tidy a dealer engine string; return None (not a guess) if unknown.
    Camry spans 2.5L I4, 3.5L V6, 2.5L Hybrid -- never hardcode."""
    if not raw:
        return None
    s = raw.strip()
    if not s:
        return None
    return s


def is_dfw_city(city: str | None) -> bool:
    if not city:
        return False
    return city.strip().lower() in DFW_CITIES


def get_with_retry(
    url: str,
    *,
    sess=None,
    attempts: int = MAX_RETRIES,
    referer: str | None = None,
    timeout: int = REQUEST_TIMEOUT_S,
):
    """GET with TLS impersonation, rotating profiles + jittered backoff on
    bot-wall responses. Returns response or None. `timeout` is per-attempt so a
    single hung host can't dominate the concurrent crawl."""
    headers = {"Referer": referer} if referer else None
    for attempt in range(1, attempts + 1):
        profile = IMPERSONATE_PROFILES[(attempt - 1) % len(IMPERSONATE_PROFILES)]
        try:
            if sess is not None:
                r = sess.get(url, timeout=timeout, headers=headers)
            else:
                r = cf.get(url, impersonate=profile, timeout=timeout, headers=headers)
        except Exception as e:  # noqa: BLE001
            log(
                f"  GET error (attempt {attempt}/{attempts}, {profile}): "
                f"{type(e).__name__}: {e}"
            )
            time.sleep(RETRY_BACKOFF_S * attempt + random.uniform(0.5, 2.0))
            continue
        if r.status_code == 200:
            return r
        log(
            f"  HTTP {r.status_code} (attempt {attempt}/{attempts}, {profile}) "
            f"for {url[:80]}..."
        )
        if attempt < attempts:
            time.sleep(RETRY_BACKOFF_S * attempt + random.uniform(0.5, 2.0))
    return None


# ----------------------------------------------------------------------------
# Dealer site registry
# ----------------------------------------------------------------------------
@dataclass
class DealerSite:
    short: str
    name: str
    host: str
    city: str
    platform: str  # "Dealer.com" | "DealerInspire" | "other"
    franchise: bool = True  # True = Toyota franchise, False = other-brand store


# DFW ALL-BRAND dealer roster: Camrys land at every brand's lot as trade-ins, so
# we query each store's used-inventory feed for make=Toyota&model=Camry. All 27
# below confirmed running the Dealer.com GET feed by live probe (June 2026). The
# many DFW dealers NOT on Dealer.com (Five Star Ford, Classic Chevrolet, Grubbs,
# Don Davis, Hiley GMC/VW, AutoNation CDJR, Huffines Chevy/CJDR/Subaru, etc.) are
# bot-walled/JS-only here but their Camry trade-ins are still captured via the
# cars.com aggregator, so total dealer coverage is well over 40.
DEALER_SITES: list[DealerSite] = [
    # --- Toyota franchises ---
    DealerSite(
        "toyota-of-plano",
        "Toyota of Plano",
        "https://www.toyotaofplano.com",
        "Plano",
        "Dealer.com",
    ),
    DealerSite(
        "toyota-of-dallas",
        "Toyota of Dallas",
        "https://www.toyotaofdallas.com",
        "Dallas",
        "Dealer.com",
    ),
    DealerSite(
        "toyota-of-richardson",
        "Toyota of Richardson",
        "https://www.toyotaofrichardson.com",
        "Richardson",
        "Dealer.com",
    ),
    DealerSite(
        "pat-lobb-toyota-mckinney",
        "Pat Lobb Toyota of McKinney",
        "https://www.toyotaofmckinney.com",
        "McKinney",
        "Dealer.com",
    ),
    DealerSite(
        "texas-toyota-grapevine",
        "Texas Toyota of Grapevine",
        "https://www.toyotaofgrapevine.com",
        "Grapevine",
        "Dealer.com",
    ),
    DealerSite(
        "vandergriff-toyota",
        "Vandergriff Toyota",
        "https://www.vandergrifftoyota.com",
        "Arlington",
        "Dealer.com",
    ),
    DealerSite(
        "freeman-toyota",
        "Freeman Toyota",
        "https://www.freemantoyota.com",
        "Hurst",
        "Dealer.com",
    ),
    DealerSite(
        "sport-city-toyota",
        "Sport City Toyota",
        "https://www.sportcitytoyota.com",
        "Dallas",
        "Dealer.com",
    ),
    # --- Honda franchises (Camry trade-ins) ---
    DealerSite(
        "vandergriff-honda",
        "Vandergriff Honda",
        "https://www.vandergriffhonda.com",
        "Arlington",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "honda-of-fort-worth",
        "Honda of Fort Worth",
        "https://www.hondaoffortworth.com",
        "Fort Worth",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "rusty-wallis-honda",
        "Rusty Wallis Honda",
        "https://www.rustywallishonda.com",
        "Dallas",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "david-mcdavid-honda-frisco",
        "David McDavid Honda of Frisco",
        "https://www.mcdavidhondafrisco.com",
        "Frisco",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "lute-riley-honda",
        "Lute Riley Honda",
        "https://www.luterileyhonda.com",
        "Richardson",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "burleson-honda",
        "Burleson Honda",
        "https://www.burlesonhonda.com",
        "Burleson",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "autonation-honda-lewisville",
        "AutoNation Honda Lewisville",
        "https://www.autonationhondalewisville.com",
        "Lewisville",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "honda-of-denton",
        "Honda of Denton",
        "https://www.hondaofdenton.com",
        "Denton",
        "Dealer.com",
        franchise=False,
    ),
    # --- other-brand franchises + superstores (Camry trade-ins) ---
    DealerSite(
        "norm-reeves-mazda-irving",
        "Norm Reeves Mazda Irving",
        "https://www.normreevesmazda.com",
        "Irving",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "eckert-hyundai",
        "Eckert Hyundai",
        "https://www.eckerthyundai.com",
        "Denton",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "huffines-hyundai-plano",
        "Huffines Hyundai Plano",
        "https://www.huffineshyundaiplano.com",
        "Plano",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "vandergriff-hyundai",
        "Vandergriff Hyundai",
        "https://www.vandergriffhyundai.com",
        "Arlington",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "grand-prairie-ford",
        "Grand Prairie Ford",
        "https://www.grandprairieford.com",
        "Grand Prairie",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "autonation-ford-frisco",
        "AutoNation Ford Frisco",
        "https://www.autonationfordfrisco.com",
        "Frisco",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "moritz-chevrolet",
        "Moritz Chevrolet",
        "https://www.moritzchevrolet.com",
        "Fort Worth",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "trophy-nissan",
        "Trophy Nissan",
        "https://www.trophynissan.com",
        "Mesquite",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "crest-nissan-frisco",
        "Crest Nissan of Frisco",
        "https://www.crestnissan.com",
        "Frisco",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "kia-of-frisco",
        "Kia of Frisco",
        "https://www.kiaoffrisco.com",
        "Frisco",
        "Dealer.com",
        franchise=False,
    ),
    DealerSite(
        "southwest-kia-mesquite",
        "Southwest Kia Mesquite",
        "https://www.southwestkiamesquite.com",
        "Mesquite",
        "Dealer.com",
        franchise=False,
    ),
]

DDC_DEFAULT_API = (
    "/apis/widget/INVENTORY_LISTING_DEFAULT_AUTO_USED:inventory-data-bus1/getInventory"
)

# Per-source outcome ledger for the final report.
SOURCE_OUTCOME: dict[str, str] = {}


def record_outcome(short: str, platform: str, outcome: str) -> None:
    SOURCE_OUTCOME[short] = f"[{platform}] {outcome}"


# ----------------------------------------------------------------------------
# Dealer.com (current GET widget feed)
# ----------------------------------------------------------------------------
def _attr_map(vehicle: dict, key: str = "attributes") -> dict[str, str]:
    out: dict[str, str] = {}
    for a in vehicle.get(key, []) or []:
        name = a.get("name")
        if name and name not in out:
            out[name] = a.get("value")
    return out


def _fetch_dealercom_inventory(
    sess, site: DealerSite, attempts: int = DEALERCOM_ATTEMPTS
) -> list[dict]:
    """Pull the full used-Camry inventory from a (new-style) Dealer.com site."""
    srp = f"{site.host}/used-inventory/index.htm?make=Toyota&model=Camry"
    r = get_with_retry(srp, sess=sess, attempts=attempts, timeout=DEALER_SRP_TIMEOUT)
    if r is None:
        raise RuntimeError("SRP fetch failed (bot-walled?)")

    m = re.search(r'"inventoryApiURL":\s*"([^"]+)"', r.text)
    if not m:
        raise RuntimeError("inventoryApiURL not in SRP (not a current Dealer.com SRP)")
    api_path = m.group(1)

    vehicles: list[dict] = []
    start = 0
    for _ in range(MAX_PAGES):
        api = (
            f"{site.host}{api_path}?make=Toyota&model=Camry&pageSize=100&start={start}"
        )
        resp = sess.get(api, timeout=REQUEST_TIMEOUT_S, headers={"Referer": srp})
        if resp.status_code != 200:
            raise RuntimeError(f"getInventory HTTP {resp.status_code}")
        j = resp.json()
        chunk = j.get("inventory", []) or []
        vehicles.extend(chunk)
        total = (j.get("pageInfo", {}) or {}).get("totalCount", len(vehicles))
        if not chunk or len(vehicles) >= total:
            break
        start += len(chunk)
        polite_sleep()
    return vehicles


def _dealercom_vehicle_to_listing(v: dict, site: DealerSite) -> Listing | None:
    make = (v.get("make") or "").strip()
    if make.lower() != "toyota" or not is_camry_model(v.get("model")):
        return None

    cond = (v.get("condition") or v.get("type") or "").lower()
    if cond and "new" in cond and "used" not in cond and "pre-owned" not in cond:
        return None

    try:
        year = int(v.get("year")) if v.get("year") is not None else None
    except (TypeError, ValueError):
        year = None

    attrs = _attr_map(v, "attributes")
    mileage = parse_int(attrs.get("odometer"))

    pricing = v.get("pricing") or {}
    price = parse_price(pricing.get("retailPrice"))
    if price is None:
        for entry in pricing.get("dprice") or []:
            cls = (entry.get("typeClass") or "").lower()
            if cls in ("askingprice", "internetprice", "saleprice"):
                price = parse_price(entry.get("value"))
                if price:
                    break

    transmission = attrs.get("normalTransmission") or attrs.get("transmission")
    drivetrain = attrs.get("normalDriveLine") or attrs.get("driveLine")
    exterior_color = attrs.get("exteriorColor")
    engine_raw = attrs.get("normalEngine") or attrs.get("engine")
    fuel = v.get("fuelType")

    uuid = v.get("uuid") or v.get("vin") or v.get("stockNumber") or ""
    link = v.get("link") or ""
    if link.startswith("/"):
        url = f"{site.host}{link}"
    elif link.startswith("http"):
        url = link
    else:
        url = f"{site.host}/used-inventory/index.htm"

    listing = Listing(
        source=f"dealer:{site.short}",
        listing_id=str(uuid),
        url=url,
        year=year,
        make=MAKE,
        model=MODEL,
        trim=(v.get("trim") or "").strip(),
        engine=normalize_engine(engine_raw),
        mileage=mileage,
        price=price,
        dealer_name=site.name,
        city=site.city,
        state="TX",
        zip=None,
        vin=v.get("vin"),
        exterior_color=exterior_color,
        transmission=combine_transmission(transmission, drivetrain),
    )
    note_body_style(listing, v.get("bodyStyle"))
    note_powertrain(listing, engine_raw, fuel, listing.trim)
    return listing


def scrape_dealer_site(site: DealerSite) -> list[Listing]:
    sess = cf.Session(impersonate="chrome131")
    sess.headers.update({"User-Agent": UA})
    tag = f"dealer:{site.short}"
    # Only Dealer.com sites have the GET widget feed; the DealerInspire/DealerOn
    # stores have been consistently blocked/JS-only, so fast-fail them (1 attempt)
    # rather than spending the full retry ladder confirming what we already know.
    attempts = (
        DEALERCOM_ATTEMPTS if site.platform == "Dealer.com" else FASTFAIL_ATTEMPTS
    )
    try:
        vehicles = _fetch_dealercom_inventory(sess, site, attempts=attempts)
    except Exception as e:  # noqa: BLE001
        log(f"{tag} ({site.name}) [{site.platform}]: SKIP -> {type(e).__name__}: {e}")
        record_outcome(site.short, site.platform, f"BLOCKED/skip ({type(e).__name__})")
        return []

    listings: dict[str, Listing] = {}
    for v in vehicles:
        try:
            row = _dealercom_vehicle_to_listing(v, site)
        except Exception as e:  # noqa: BLE001
            log(f"  {tag}: skipped a vehicle: {e}")
            continue
        if row is None:
            continue
        key = (row.vin or row.listing_id or "").upper()
        if key and key not in listings:
            listings[key] = row

    camry_total = sum(
        1
        for v in vehicles
        if (v.get("make") or "").lower() == "toyota" and is_camry_model(v.get("model"))
    )
    log(
        f"{tag} ({site.name}) [{site.platform}]: {len(vehicles)} units in feed, "
        f"{camry_total} Camry -> {len(listings)} kept"
    )
    record_outcome(site.short, site.platform, f"worked, {len(listings)} Camry")
    return list(listings.values())


# ----------------------------------------------------------------------------
# CarMax (semi-public JSON search API)
# ----------------------------------------------------------------------------
CARMAX_API = "https://www.carmax.com/cars/api/search/run"
CARMAX_TAKE = 24


def scrape_carmax() -> list[Listing]:
    tag = "carmax"
    listings: dict[str, Listing] = {}
    seen_total = 0
    try:
        # /cars/toyota/camry facet returns BOTH "Camry" and "Camry Hybrid".
        base = (
            f"{CARMAX_API}?uri=%2Fcars%2Ftoyota%2Fcamry"
            f"&zipCode={ZIP_CENTER}&radius=radius-{RADIUS_MI}"
        )
        skip = 0
        total = None
        for _ in range(MAX_PAGES):
            url = f"{base}&skip={skip}&take={CARMAX_TAKE}"
            r = get_with_retry(url, attempts=4)
            if r is None:
                log(f"{tag}: page at skip={skip} failed; stopping pagination")
                break
            j = r.json()
            items = j.get("items", []) or []
            if total is None:
                total = j.get("totalCount")
                log(f"{tag}: totalCount={total} within {RADIUS_MI} mi of {ZIP_CENTER}")
            if not items:
                break
            for it in items:
                seen_total += 1
                row = _carmax_item_to_listing(it)
                if row is None:
                    continue
                key = (row.vin or row.listing_id or "").upper()
                if key and key not in listings:
                    listings[key] = row
            skip += CARMAX_TAKE
            if total is not None and skip >= total:
                break
            polite_sleep()
        log(f"{tag}: {seen_total} items seen -> {len(listings)} Camry kept")
        record_outcome("carmax", "CarMax JSON API", f"worked, {len(listings)} Camry")
        return list(listings.values())
    except Exception as e:  # noqa: BLE001
        log(f"{tag}: FAILED -> {type(e).__name__}: {e}")
        record_outcome("carmax", "CarMax JSON API", f"FAILED ({type(e).__name__})")
        return []


def _carmax_item_to_listing(it: dict) -> Listing | None:
    if (it.get("make") or "").strip().lower() != "toyota":
        return None
    if not is_camry_model(it.get("model")):
        return None
    year = parse_int(it.get("year"))
    stock = it.get("stockNumber")
    vin = it.get("vin")
    store_city = (it.get("storeCity") or "").strip()
    state = (it.get("stateAbbreviation") or "TX").strip()

    # Engine: CarMax gives engineSize + engineType + cylinders. Build a clean
    # string when meaningful; leave null otherwise (never guess).
    eng_size = (it.get("engineSize") or "").strip()
    eng_type = (it.get("engineType") or "").strip()
    cyls = it.get("cylinders")
    fuel = (it.get("fuelType") or "").strip()
    engine = None
    parts = []
    if eng_size and eng_size not in ("0.0L", "0L"):
        parts.append(eng_size)
    if cyls and str(cyls) not in ("0", "None"):
        parts.append(f"{cyls}-cyl")
    elif eng_type and eng_type.lower() not in ("electric", "gas", "gasoline"):
        parts.append(eng_type)
    if parts:
        engine = " ".join(parts)

    model = (it.get("model") or MODEL).strip()  # "Camry" or "Camry Hybrid"

    url = (
        f"https://www.carmax.com/car/{stock}"
        if stock
        else "https://www.carmax.com/cars/toyota/camry"
    )

    listing = Listing(
        source="carmax",
        listing_id=str(stock or vin or ""),
        url=url,
        year=year,
        make=MAKE,
        model=MODEL,  # canonical; powertrain side-channel notes hybrid
        trim=(it.get("trim") or "").strip(),
        engine=engine,
        mileage=parse_int(it.get("mileage")),
        price=parse_price(it.get("basePrice")),
        dealer_name=f"CarMax {it.get('storeName') or store_city}".strip(),
        city=store_city or "Dallas",
        state=state,
        zip=None,
        vin=vin,
        exterior_color=(it.get("exteriorColor") or "").strip() or None,
        transmission=combine_transmission(it.get("transmission"), it.get("driveTrain")),
    )
    note_body_style(listing, it.get("body"))
    note_powertrain(listing, engine, fuel or model, model)
    return listing


# ----------------------------------------------------------------------------
# cars.com (supplementary; DFW-wide with client-side region gate)
# ----------------------------------------------------------------------------
def scrape_cars_com() -> list[Listing]:
    listings: dict[str, Listing] = {}
    base = (
        "https://www.cars.com/shopping/results/"
        "?stock_type=used"
        "&makes[]=toyota"
        "&models[]=toyota-camry"  # verified slug
        f"&maximum_distance={RADIUS_MI}"
        f"&zip={ZIP_CENTER}"
    )

    dropped_ship = 0
    dropped_region = 0
    page = 1
    last_page_ids: set[str] = set()
    while page <= CARS_MAX_PAGES:
        url = f"{base}&page={page}" if page > 1 else base
        log(f"cars.com page {page} -> GET {url[:90]}...")
        r = get_with_retry(url)
        if r is None:
            log("  giving up on this page after retries; stopping pagination")
            break

        tree = HTMLParser(r.text)
        cards = tree.css("[id^=vehicle-card]")
        log(f"  cards on page: {len(cards)}")
        if not cards:
            break

        page_ids: set[str] = set()
        new_on_page = 0
        for card in cards:
            try:
                listing, drop = _parse_cars_com_card(card)
            except Exception as e:  # noqa: BLE001
                log(f"  skipped a card: {e}")
                continue
            if listing is None:
                if drop == "ship":
                    dropped_ship += 1
                elif drop == "region":
                    dropped_region += 1
                continue
            page_ids.add(listing.listing_id)
            if listing.listing_id not in listings:
                listings[listing.listing_id] = listing
                new_on_page += 1

        log(f"  new listings added: {new_on_page} (running total: {len(listings)})")
        if new_on_page == 0:
            log("  no new listings; stopping")
            break
        if (
            last_page_ids
            and len(page_ids & last_page_ids) / max(1, len(page_ids)) >= 0.8
        ):
            log("  high overlap with previous page; stopping")
            break
        last_page_ids = page_ids
        page += 1
        polite_sleep()

    out = [l for l in listings.values() if is_camry_model(l.model)]
    log(
        f"cars.com: {len(out)} kept "
        f"(dropped {dropped_ship} ship-to-you, {dropped_region} out-of-region)"
    )
    record_outcome("cars.com", "cars.com", f"worked, {len(out)} Camry")
    return out


def _parse_cars_com_card(card) -> tuple[Listing | None, str | None]:
    """Returns (listing, None) or (None, 'ship'|'region').
    cars.com ignores maximum_distance and pads with ship-to-you / out-of-region
    inventory; enforce the DFW region client-side."""
    raw = card.attributes.get("data-vehicle-details", "")
    if not raw:
        return None, None
    d = json.loads(html.unescape(raw))

    listing_id = d.get("listingId") or card.attributes.get("data-listing-id", "")
    if not listing_id:
        return None, None

    if d.get("deliveryType"):
        return None, "ship"

    spans = [n.text(strip=True) for n in card.css("span") if n.text(strip=True)]
    dealer_name = None
    city = ""
    state = ""
    distance_mi: int | None = None
    loc_match = None
    for s in reversed(spans):
        m = re.match(r"^([A-Za-z .'-]+),\s*([A-Z]{2})\b(?:\s*\((\d+)\s*mi\))?", s)
        if m:
            loc_match = m
            city = m.group(1).strip()
            state = m.group(2).strip()
            if m.group(3):
                distance_mi = int(m.group(3))
            break

    if distance_mi is not None and distance_mi > RADIUS_MI:
        return None, "region"
    # Region gate: keep TX-metro cities; drop out-of-state padding. Only enforce
    # when we have a recognizable location.
    if state and state != "TX":
        return None, "region"
    if city and not is_dfw_city(city):
        # Allow TX cities even if not in our explicit metro set (radius already
        # constrained), but drop clearly-distant ones flagged by distance.
        if distance_mi is not None and distance_mi > RADIUS_MI:
            return None, "region"

    if loc_match:
        loc_str = loc_match.group(0)
        for i in range(len(spans) - 1, -1, -1):
            if spans[i].startswith(loc_str.split(",")[0] + ","):
                for j in range(i - 1, max(i - 4, -1), -1):
                    cand = spans[j]
                    if re.match(r"^\d+(\.\d+)?$", cand):
                        continue
                    if cand.lower().startswith("used "):
                        continue
                    if cand.startswith("$") or "mi." in cand:
                        continue
                    dealer_name = cand
                    break
                break

    cg = card.css_first("card-gallery")
    href = cg.attributes.get("data-card-href", "") if cg else ""
    full_url = (
        f"https://www.cars.com{href}"
        if href.startswith("/")
        else (href or f"https://www.cars.com/vehicledetail/{listing_id}/")
    )

    try:
        year = int(d.get("year")) if d.get("year") else None
    except (TypeError, ValueError):
        year = None

    model = (d.get("model") or MODEL).strip()
    listing = Listing(
        source="cars.com",
        listing_id=str(listing_id),
        url=full_url,
        year=year,
        make=MAKE,
        model=MODEL if is_camry_model(model) else model,
        trim=(d.get("trim") or "").strip(),
        engine=None,  # card JSON has no engine field
        mileage=parse_int(d.get("mileage")),
        price=parse_price(d.get("price")),
        dealer_name=dealer_name,
        city=city,
        state=state or "TX",
        zip=(d.get("seller") or {}).get("zip"),
        vin=d.get("vin"),
        exterior_color=d.get("exteriorColor"),
        transmission=combine_transmission(None, d.get("drivetrain")),
    )
    note_body_style(listing, d.get("bodyStyle"))
    note_powertrain(listing, None, model, listing.trim)
    return listing, None


# ----------------------------------------------------------------------------
# craigslist Dallas (supplementary)
# ----------------------------------------------------------------------------
CL_TITLE_RE = re.compile(r"\bcamry\b", re.I)


def scrape_craigslist() -> list[Listing]:
    by_id: dict[str, Listing] = {}
    variants = [
        ("auto_make_model=toyota%20camry", "mm"),
        ("query=toyota+camry", "q"),
    ]
    for qs, tag in variants:
        url = (
            "https://dallas.craigslist.org/search/cta?"
            f"{qs}"
            f"&postal={ZIP_CENTER}"
            f"&search_distance={RADIUS_MI}"
        )
        log(f"craigslist ({tag}) -> GET {url[:90]}...")
        r = get_with_retry(url, attempts=3)
        if r is None:
            log("  craigslist fetch failed; skipping variant")
            continue
        tree = HTMLParser(r.text)
        items = tree.css(".cl-static-search-result")
        log(f"  static results: {len(items)}")
        for it in items:
            try:
                l = _parse_craigslist_item(it)
            except Exception as e:  # noqa: BLE001
                log(f"  skipped craigslist item: {e}")
                continue
            if l is not None and l.listing_id not in by_id:
                by_id[l.listing_id] = l
        polite_sleep()

    log(f"craigslist: {len(by_id)} Camry kept")
    record_outcome("craigslist", "craigslist", f"worked, {len(by_id)} Camry")
    return list(by_id.values())


def _parse_craigslist_item(item) -> Listing | None:
    a = item.css_first("a")
    if not a:
        return None
    url = a.attributes.get("href", "")
    title = item.attributes.get("title", "") or (
        item.css_first(".title").text(strip=True) if item.css_first(".title") else ""
    )
    if not CL_TITLE_RE.search(title):
        return None

    p = item.css_first(".price")
    price_text = p.text(strip=True) if p else ""
    loc_node = item.css_first(".location")
    location = loc_node.text(strip=True) if loc_node else ""

    m_year = re.search(r"\b(19|20)\d{2}\b", title)
    year = int(m_year.group(0)) if m_year else None

    tl = title.lower()
    trim = ""
    for cand in ("xse", "xle", "se nightshade", "se", "trd", "le", "l "):
        if re.search(rf"\bcamry\b.*\b{re.escape(cand.strip())}\b", tl):
            trim = cand.strip().upper()
            break

    m_id = re.search(r"/(\d+)\.html", url)
    listing_id = m_id.group(1) if m_id else url

    listing = Listing(
        source="craigslist",
        listing_id=str(listing_id),
        url=url,
        year=year,
        make=MAKE,
        model=MODEL,
        trim=trim,
        engine=None,
        mileage=None,
        price=parse_price(price_text),
        dealer_name=None,
        city=location or "",
        state="TX",
        zip=None,
        vin=None,
        exterior_color=None,
        transmission=combine_transmission(
            None, "AWD" if re.search(r"\bawd\b", tl) else None
        ),
    )
    note_powertrain(listing, None, "hybrid" if "hybrid" in tl else None, trim)
    return listing


# ----------------------------------------------------------------------------
# Orchestration
# ----------------------------------------------------------------------------
def scrape_all_dealers() -> list[Listing]:
    """Fetch every dealer site concurrently. Each site is a distinct host with
    its own curl_cffi session, so the pool is fast without hammering anyone."""
    out: list[Listing] = []
    with ThreadPoolExecutor(max_workers=MAX_WORKERS, thread_name_prefix="dealer") as ex:
        futs = {ex.submit(scrape_dealer_site, s): s for s in DEALER_SITES}
        for fut in as_completed(futs):
            s = futs[fut]
            try:
                out.extend(fut.result())
            except Exception as e:  # noqa: BLE001
                log(f"dealer task {s.short} crashed: {type(e).__name__}: {e}")
                record_outcome(s.short, s.platform, f"CRASH ({type(e).__name__})")
    return out


# ----------------------------------------------------------------------------
# Schema + DataFrame assembly (identical to the sibling projects)
# ----------------------------------------------------------------------------
SCHEMA = {
    "source": pl.Utf8,
    "listing_id": pl.Utf8,
    "url": pl.Utf8,
    "year": pl.Int16,
    "make": pl.Utf8,
    "model": pl.Utf8,
    "trim": pl.Utf8,
    "engine": pl.Utf8,
    "mileage": pl.Int32,
    "price": pl.Float64,
    "dealer_name": pl.Utf8,
    "city": pl.Utf8,
    "state": pl.Utf8,
    "zip": pl.Utf8,
    "vin": pl.Utf8,
    "exterior_color": pl.Utf8,
    "transmission": pl.Utf8,
    "scraped_at": pl.Datetime(time_unit="us", time_zone="UTC"),
}


def _dedupe(df: pl.DataFrame) -> pl.DataFrame:
    """Dedupe by VIN (case-insensitive); fallback (source, listing_id).

    Collision policy: dealership inventory is the PRIMARY goal and carries the
    richest per-listing data (real trim + engine + transmission + drivetrain
    straight from the feed), whereas cars.com cards have NO engine field. So on
    a VIN collision we prefer, in order:
        1. the most authoritative SOURCE  (dealer feed > CarMax > cars.com > craigslist)
        2. the most-complete row          (most non-null rich columns)
        3. the lowest price
    Dealers heavily syndicate to cars.com, so without the source preference the
    cars.com (engine-less) copy would win and we'd lose the powertrain data.
    """
    if df.is_empty():
        return df

    src_rank = (
        pl.when(pl.col("source").str.starts_with("dealer:"))
        .then(0)
        .when(pl.col("source") == "carmax")
        .then(1)
        .when(pl.col("source") == "cars.com")
        .then(2)
        .otherwise(3)
    )
    rich_cols = [
        "mileage",
        "price",
        "dealer_name",
        "zip",
        "vin",
        "exterior_color",
        "transmission",
        "engine",
    ]
    df = df.with_columns(
        src_rank.alias("_src_rank"),
        sum(pl.col(c).is_not_null().cast(pl.Int32) for c in rich_cols).alias("_score"),
        pl.col("vin").str.to_uppercase().alias("_vin_key"),
    )
    df = df.with_columns(
        pl.when(
            pl.col("_vin_key").is_not_null() & (pl.col("_vin_key").str.len_chars() > 0)
        )
        .then(pl.col("_vin_key"))
        .otherwise(
            pl.format(
                "{}|{}|{}", pl.lit("NOVIN"), pl.col("source"), pl.col("listing_id")
            )
        )
        .alias("_dedupe_key")
    )
    df = (
        df.sort(
            ["_src_rank", "_score", "price", "source"],
            descending=[False, True, False, False],
            nulls_last=True,
        )
        .unique(subset=["_dedupe_key"], keep="first", maintain_order=True)
        .drop(["_src_rank", "_score", "_vin_key", "_dedupe_key"])
    )
    return df


def build_df(rows: Iterable[Listing]) -> pl.DataFrame:
    records = [asdict(r) for r in rows]
    if not records:
        return pl.DataFrame(schema=SCHEMA)
    df = pl.DataFrame(records, schema_overrides=SCHEMA)
    df = _dedupe(df)
    return df.sort(["source", "price"], descending=[False, False], nulls_last=True)


# ----------------------------------------------------------------------------
# Report helpers
# ----------------------------------------------------------------------------
def trim_bucket(trim: str | None) -> str:
    t = (trim or "").strip().lower()
    if not t:
        return "(unspecified)"
    if "xse" in t:
        return "XSE"
    if "xle" in t:
        return "XLE"
    if "trd" in t:
        return "TRD"
    if "nightshade" in t:
        return "SE Nightshade"
    if re.search(r"\bse\b", t):
        return "SE"
    if re.search(r"\ble\b", t):
        return "LE"
    if re.search(r"^l\b", t) or t == "l":
        return "L"
    return f"other: {trim}"


# ----------------------------------------------------------------------------
# Main
# ----------------------------------------------------------------------------
def main() -> None:
    t0 = time.monotonic()
    log("Starting Toyota Camry DFW dealership scrape...")
    log(
        f"Center zip {ZIP_CENTER}, radius {RADIUS_MI} mi, {MAKE} {MODEL}, "
        f"all years/trims/powertrains; PRIMARY = dealership inventory"
    )
    log("Skipping autotrader/cargurus/edmunds (documented blockers)")

    all_listings: list[Listing] = []

    # All four source groups are independent and hit different hosts, so run them
    # concurrently. scrape_all_dealers itself fans out over its own pool, so the
    # whole crawl finishes in ~max(source) time instead of the sum.
    source_fns = {
        "dealerships": scrape_all_dealers,  # PRIMARY (own internal pool)
        "carmax": scrape_carmax,
        "cars.com": scrape_cars_com,
        "craigslist": scrape_craigslist,
    }
    log(
        f"=== Fetching {len(source_fns)} source groups concurrently "
        f"(dealers fan out to {MAX_WORKERS} workers) ==="
    )
    with ThreadPoolExecutor(
        max_workers=len(source_fns), thread_name_prefix="source"
    ) as ex:
        futs = {ex.submit(fn): name for name, fn in source_fns.items()}
        for fut in as_completed(futs):
            name = futs[fut]
            try:
                rows = fut.result()
                all_listings.extend(rows)
                log(f"[{name}] returned {len(rows)} rows")
            except Exception as e:  # noqa: BLE001
                log(f"[{name}] FAILED (continuing): {type(e).__name__}: {e}")

    log(
        f"=== fetch complete in {time.monotonic() - t0:.1f}s "
        f"({len(all_listings)} raw rows pre-dedupe) ==="
    )

    df = build_df(all_listings)
    df.write_parquet(OUT_PARQUET)
    df.write_csv(OUT_CSV)
    log(f"Wrote parquet -> {OUT_PARQUET}")
    log(f"Wrote csv     -> {OUT_CSV}")

    # Auto-run the browser scraper for the JS-only / bot-walled dealers that the
    # HTTP pass can't reach, and merge the results in. Opt out with --no-browser.
    # Graceful no-op if Playwright isn't installed.
    if "--no-browser" not in sys.argv:
        log("=== browser pass (JS-only / bot-walled dealers) ===")
        try:
            import scrape_browser

            bdf = scrape_browser.run(merge=True, quiet=True)
            if bdf.height:
                df = pl.read_parquet(OUT_PARQUET)  # reload merged set for the report
                log(f"browser pass added {bdf.height} rows; dataset now {df.height}")
        except ImportError:
            log(
                "browser pass SKIPPED (playwright not installed; "
                "`pip install playwright && playwright install chromium`)"
            )
        except Exception as e:  # noqa: BLE001
            log(f"browser pass SKIPPED ({type(e).__name__}: {e})")

    # ------------------------------------------------------------------ report
    print()
    print("=" * 74)
    print("RESULT SUMMARY")
    print("=" * 74)
    print(f"df.shape: {df.shape}")

    print("\n--- per-source outcomes (all targeted dealers/sources) ---")
    for short, outcome in SOURCE_OUTCOME.items():
        print(f"  {short:32} {outcome}")

    print("\n--- per-source row counts ---")
    if df.height:
        print(
            df.group_by("source")
            .agg(pl.len().alias("count"))
            .sort("count", descending=True)
        )
    else:
        print("(no rows)")

    if df.height:
        print("\n--- price / mileage stats ---")
        print(
            df.select(
                pl.col("price").min().alias("price_min"),
                pl.col("price").median().alias("price_median"),
                pl.col("price").max().alias("price_max"),
                pl.col("mileage").min().alias("mi_min"),
                pl.col("mileage").median().alias("mi_median"),
                pl.col("mileage").max().alias("mi_max"),
            )
        )

        print("\n--- year distribution ---")
        print(df.group_by("year").agg(pl.len().alias("count")).sort("year"))

        print("\n--- trim breakdown (normalized buckets; `trim` keeps raw) ---")
        tc: dict[str, int] = {}
        for (t,) in df.select(["trim"]).iter_rows():
            b = trim_bucket(t)
            tc[b] = tc.get(b, 0) + 1
        for k, v in sorted(tc.items(), key=lambda kv: -kv[1]):
            print(f"  {k}: {v}")

        print("\n--- powertrain breakdown (side-channel I4/V6/Hybrid) ---")
        pc: dict[str, int] = {}
        for src, lid, vin in df.select(["source", "listing_id", "vin"]).iter_rows():
            cls = lookup(POWERTRAIN, src, lid, vin) or "(unknown)"
            pc[cls] = pc.get(cls, 0) + 1
        for k, v in sorted(pc.items(), key=lambda kv: -kv[1]):
            print(f"  {k}: {v}")

        print("\n--- body style breakdown (side-channel) ---")
        bc: dict[str, int] = {}
        for src, lid, vin in df.select(["source", "listing_id", "vin"]).iter_rows():
            b = lookup(BODY_STYLE, src, lid, vin) or "(unknown)"
            bc[b] = bc.get(b, 0) + 1
        for k, v in sorted(bc.items(), key=lambda kv: -kv[1]):
            print(f"  {k}: {v}")

    print("\n--- df.head(10) ---")
    with pl.Config(tbl_cols=-1, tbl_width_chars=240, fmt_str_lengths=40):
        print(df.head(10))


if __name__ == "__main__":
    main()
