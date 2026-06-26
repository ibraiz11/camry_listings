#!/usr/bin/env python3
"""
Browser-driven Camry scraper for the DFW dealers that the plain-HTTP scraper
(scrape.py) CANNOT reach: DealerInspire (Akamai/DataDome) and DealerOn (JS-only)
stores whose inventory is rendered client-side and/or sits behind a bot wall that
403s curl_cffi.

Why a real browser: a genuine Chromium engine executes the page's JS, makes the
inventory XHR itself, and presents a real TLS/JS fingerprint -- so it renders the
exact sites that block raw HTTP.

Two run modes (the second is the "in-app browser" fallback you asked for):

    # headless (default) -- works for many DealerInspire/DealerOn sites
    .../python scrape_browser.py

    # VISIBLE real-Chrome window with a persistent profile -- use this when a site
    # blocks headless (DataDome adapts to repeated headless hits). The visible
    # Chrome carries real cookies/fingerprint and gets through.
    HEADLESS=0 .../python scrape_browser.py
    # (one-time: .../python -m playwright install chrome   # real Chrome channel)

Extraction is multi-strategy, most-complete first, per dealer:
    1. intercept the inventory JSON XHR (Cars Commerce / Algolia / DealerOn API)
    2. parse <script type=application/ld+json> Vehicle objects from rendered DOM
    3. parse visible vehicle cards (data-* attrs + card text regex)

Rows use the SAME schema as scrape.py and are written to listings_browser.parquet
/ .csv. Pass --merge to fold them into listings.parquet and re-dedupe (so the
browser-only dealers join the main dataset).

    .../python scrape_browser.py --merge
"""

from __future__ import annotations

import json
import os
import re
import sys
import time

import polars as pl
from playwright.sync_api import sync_playwright
from playwright_stealth import stealth_sync

# Reuse the schema + parsing/normalization helpers from the HTTP scraper.
import scrape as S
from scrape import (
    MAKE,
    MODEL,
    SCHEMA,
    Listing,
    _dedupe,
    build_df,
    combine_transmission,
    log,
    normalize_engine,
    note_body_style,
    note_powertrain,
    parse_int,
    parse_price,
)


def fetch_dealer_inventory(url: str):
    with sync_playwright() as p:
        browser = p.chromium.launch(headless=True)
        # Standardize the user agent to avoid headless fingerprinting
        context = browser.new_context(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            viewport={"width": 1920, "height": 1080},
        )

        page = context.new_page()
        stealth_sync(page)  # Injects evasions to override navigator.webdriver

        page.goto(url, wait_until="domcontentloaded")
        html = page.content()
        browser.close()
        return html


def _is_target(model_str) -> bool:
    """Make/model-agnostic model match (works for Camry and Mazda3): normalized
    model starts with the configured MODEL (spaces stripped, so 'Mazda 3'=='Mazda3')."""
    if not model_str:
        return False
    return (
        str(model_str)
        .strip()
        .lower()
        .replace(" ", "")
        .startswith(MODEL.lower().replace(" ", ""))
    )


HERE = os.path.dirname(os.path.abspath(__file__))
OUT_PARQUET = os.path.join(HERE, "listings_browser.parquet")
OUT_CSV = os.path.join(HERE, "listings_browser.csv")
MAIN_PARQUET = os.path.join(HERE, "listings.parquet")
MAIN_CSV = os.path.join(HERE, "listings.csv")

HEADLESS = os.environ.get("HEADLESS", "1") not in ("0", "false", "False")
PROFILE_DIR = os.path.join(HERE, ".chrome_profile")
CUR_YEAR = S.SCRAPED_AT.year  # used to spot new-car leakage on used SRPs
_HOST = ""  # scheme+host of the dealer currently being scraped (for relative URLs)
UA = S.UA
NAV_TIMEOUT = 45_000
RENDER_WAIT = 6_000

# DFW dealers that scrape.py can't pull (JS-only / bot-walled). Each entry lists
# candidate SRP URLs (first that renders vehicle data wins). Reusable for the
# Mazda Algolia lots too -- just point MAKE/MODEL + hosts at them.
BROWSER_DEALERS = [
    # short, name, city, platform, [candidate SRP urls]
    (
        "toyota-of-irving",
        "Toyota of Irving",
        "Irving",
        "DealerInspire",
        [
            "https://www.toyotaofirving.com/used-vehicles/?_dFR%5Bmake%5D%5B0%5D=Toyota&_dFR%5Bmodel%5D%5B0%5D=Camry",
            "https://www.toyotaofirving.com/used-vehicles/",
        ],
    ),
    (
        "toyota-of-rockwall",
        "Toyota of Rockwall",
        "Rockwall",
        "DealerInspire",
        [
            "https://www.toyotaofrockwall.com/used-vehicles/?_dFR%5Bmake%5D%5B0%5D=Toyota&_dFR%5Bmodel%5D%5B0%5D=Camry",
            "https://www.toyotaofrockwall.com/used-vehicles/",
        ],
    ),
    (
        "toyota-of-denton",
        "Toyota of Denton",
        "Denton",
        "DealerOn",
        [
            "https://www.toyotaofdenton.com/searchused.aspx?Make=Toyota&Model=Camry",
            "https://www.toyotaofdenton.com/used-vehicles/Toyota-Camry",
            "https://www.toyotaofdenton.com/used-inventory/index.htm",
        ],
    ),
    (
        "lonestar-toyota-lewisville",
        "Lone Star Toyota of Lewisville",
        "Lewisville",
        "DealerOn",
        [
            "https://www.lonestartoyotalewisville.com/used-vehicles/Toyota-Camry",
            "https://www.lonestartoyotalewisville.com/searchused.aspx?Model=Camry",
        ],
    ),
]


# ---------------------------------------------------------------------------
# Generic mappers (work across Cars Commerce / Algolia / DealerOn / JSON-LD)
# ---------------------------------------------------------------------------
def _first(d: dict, *keys):
    for k in keys:
        v = d.get(k)
        if v not in (None, "", []):
            return v
    return None


def _vehicle_dict_to_listing(it: dict, dealer) -> Listing | None:
    short, name, city, platform, _ = dealer
    make = str(_first(it, "make", "Make", "make_name") or "")
    model = str(_first(it, "model", "Model", "model_name") or "")
    if make.lower() != MAKE.lower() or not _is_target(model):
        return None
    cond = str(
        _first(it, "type", "condition", "inventory_type", "stock_type", "itemCondition")
        or ""
    ).lower()
    if cond == "demo" or (
        "new" in cond and "used" not in cond and "pre-owned" not in cond
    ):
        return None
    year = parse_int(_first(it, "year", "Year", "model_year"))
    mileage = parse_int(_first(it, "mileage", "odometer", "miles", "Mileage"))
    # New cars leak into used-SRP JSON-LD (no used/new flag there): drop near-zero
    # odometers and current-or-future model years that have no odometer at all.
    if mileage is not None and mileage < 200:
        return None
    if mileage is None and year is not None and year >= CUR_YEAR:
        return None

    url = _first(it, "canonical_url", "vdp_url", "link", "url", "href") or ""
    if isinstance(url, str) and url.startswith("/"):
        url = _HOST + url

    price = None
    for k in (
        "our_price",
        "sale_price",
        "internet_price",
        "price",
        "list_price",
        "selling_price",
        "msrp",
    ):
        price = parse_price(it.get(k))
        if price:
            break

    listing = Listing(
        source=f"dealer:{short}",
        listing_id=str(
            _first(it, "vin", "objectID", "stock", "stock_number", "id") or ""
        ),
        url=url or "",
        year=year,
        make=MAKE,
        model=MODEL,
        trim=str(_first(it, "trim", "Trim", "trim_level") or "").strip(),
        engine=normalize_engine(
            _first(it, "engine", "engine_description", "engine_size")
        ),
        mileage=mileage,
        price=price,
        dealer_name=name,
        city=city,
        state="TX",
        zip=None,
        vin=_first(it, "vin", "Vin", "VIN"),
        exterior_color=_first(
            it, "exterior_color", "ext_color", "exteriorColor", "color"
        ),
        transmission=combine_transmission(
            _first(it, "transmission", "transmission_description"),
            _first(it, "drivetrain", "drive_line", "drivetrain_description"),
        ),
    )
    note_body_style(listing, str(_first(it, "body", "body_style", "bodyStyle") or ""))
    note_powertrain(
        listing, listing.engine, _first(it, "fuel_type", "fueltype"), listing.trim
    )
    return listing


def _find_vehicle_arrays(obj, out):
    """Walk a JSON blob; collect any list of dicts whose items look like vehicles."""
    if isinstance(obj, list):
        if (
            obj
            and isinstance(obj[0], dict)
            and any(k in obj[0] for k in ("vin", "VIN", "vehicleIdentificationNumber"))
        ):
            out.append(obj)
        else:
            for x in obj:
                _find_vehicle_arrays(x, out)
    elif isinstance(obj, dict):
        for v in obj.values():
            _find_vehicle_arrays(v, out)


def _ld_to_listing(it: dict, dealer) -> Listing | None:
    """Map a schema.org Car/Vehicle JSON-LD object."""
    flat = {
        "make": (it.get("brand") or {}).get("name")
        if isinstance(it.get("brand"), dict)
        else it.get("brand"),
        "model": it.get("model"),
        "trim": it.get("vehicleConfiguration") or it.get("trim"),
        "year": it.get("vehicleModelDate")
        or it.get("modelDate")
        or it.get("productionDate"),
        "vin": it.get("vehicleIdentificationNumber"),
        "url": it.get("url"),
        "exterior_color": it.get("color"),
        "transmission": it.get("vehicleTransmission"),
        "condition": (it.get("itemCondition") or ""),  # schema.org Used/NewCondition
    }
    odo = it.get("mileageFromOdometer")
    flat["mileage"] = odo.get("value") if isinstance(odo, dict) else odo
    offers = it.get("offers")
    if isinstance(offers, list):
        offers = offers[0] if offers else {}
    if isinstance(offers, dict):
        flat["price"] = offers.get("price")
    eng = it.get("vehicleEngine")
    if isinstance(eng, dict):
        flat["engine"] = eng.get("name") or eng.get("engineType")
    return _vehicle_dict_to_listing(flat, dealer)


# ---------------------------------------------------------------------------
# Browser driver
# ---------------------------------------------------------------------------
def _new_page(p, browser_box):
    """Return a fresh page. browser_box caches the browser/persistent-context."""
    if browser_box["ctx"] is not None:  # persistent (headed) context
        return browser_box["ctx"].new_page()
    if browser_box["browser"] is None:
        browser_box["browser"] = p.chromium.launch(headless=True)
    ctx = browser_box["browser"].new_context(
        user_agent=UA, viewport={"width": 1400, "height": 950}, locale="en-US"
    )
    return ctx.new_page()


def _open_browser(p, browser_box):
    if HEADLESS:
        browser_box["browser"] = p.chromium.launch(headless=True)
        log("browser: headless Chromium")
        return
    # Visible real-Chrome with a persistent profile -- the in-app-browser fallback.
    try:
        browser_box["ctx"] = p.chromium.launch_persistent_context(
            PROFILE_DIR,
            headless=False,
            channel="chrome",
            viewport={"width": 1400, "height": 950},
            user_agent=UA,
            locale="en-US",
        )
        log("browser: VISIBLE real Chrome (persistent profile)")
    except Exception as e:  # noqa: BLE001
        browser_box["browser"] = p.chromium.launch(headless=False)
        log(f"browser: visible Chromium (real Chrome unavailable: {e})")


def scrape_dealer(p, browser_box, dealer) -> list[Listing]:
    global _HOST
    short, name, city, platform, urls = dealer
    tag = f"dealer:{short}"
    m_host = re.match(r"(https?://[^/]+)", urls[0])
    _HOST = m_host.group(1) if m_host else ""
    page = _new_page(p, browser_box)
    captured: list = []
    page.on("response", lambda r: _maybe_capture(r, captured))

    rendered_url = None
    for url in urls:
        try:
            resp = page.goto(url, timeout=NAV_TIMEOUT, wait_until="domcontentloaded")
            if resp and resp.status == 404:
                continue
            page.wait_for_timeout(RENDER_WAIT)
            for _ in range(3):  # trigger lazy XHR / lazy cards
                page.mouse.wheel(0, 4000)
                page.wait_for_timeout(1200)
            rendered_url = url
            break
        except Exception as e:  # noqa: BLE001
            log(f"  {tag}: nav failed for {url[:70]} -> {type(e).__name__}")
    if rendered_url is None:
        log(f"{tag} ({name}) [{platform}]: no SRP rendered (all candidates failed/404)")
        _safe_close(page)
        S.record_outcome(short, platform, "browser: no SRP rendered")
        return []

    raw: list[Listing] = []
    via = "JSON"

    # strategy 1: captured inventory JSON (parse every vehicle array; dedup later)
    for body in captured:
        try:
            j = json.loads(body)
        except Exception:
            continue
        arrays: list = []
        _find_vehicle_arrays(j, arrays)
        for arr in arrays:
            for it in arr:
                _add(raw, _vehicle_dict_to_listing(it, dealer))

    # strategy 2: JSON-LD in rendered DOM
    if not raw:
        via = "JSON-LD"
        try:
            lds = page.eval_on_selector_all(
                'script[type="application/ld+json"]', "els=>els.map(e=>e.textContent)"
            )
        except Exception:
            lds = []
        for s in lds:
            try:
                d = json.loads(s)
            except Exception:
                continue
            for it in d if isinstance(d, list) else [d]:
                if str(it.get("@type", "")).lower() in ("car", "vehicle", "product"):
                    _add(raw, _ld_to_listing(it, dealer))

    # strategy 3: visible cards (text regex). Prefer VIN-bearing nodes; only fall
    # back to generic card selectors if the page exposes no data-vin anywhere
    # (avoids picking up a second, VIN-less render of every car).
    if not raw:
        via = "DOM"
        for sel in (
            "[data-vin]",
            "[class*=vehicle-card],[class*=vehicleCard],.hit,li[data-vehicle]",
        ):
            try:
                cards = page.eval_on_selector_all(
                    sel,
                    "els=>els.slice(0,200).map(e=>({vin:e.getAttribute('data-vin'),"
                    "text:e.innerText, href:(e.querySelector('a[href]')||{}).href}))",
                )
            except Exception:
                cards = []
            if cards:
                for c in cards:
                    _add(raw, _card_to_listing(c, dealer))
                break

    listings = _dedupe_rows(raw)  # collapse vin/null-vin twins (same car, two entries)
    n = len(listings)
    log(f"{tag} ({name}) [{platform}]: {n} {MODEL} via {via} ({rendered_url[:60]})")
    S.record_outcome(
        short,
        platform,
        f"browser worked, {n} {MODEL}"
        if n
        else f"browser: rendered but 0 {MODEL} parsed",
    )
    _safe_close(page)
    return listings


def _dedupe_rows(rows: list[Listing]) -> list[Listing]:
    """Collapse duplicates. Dealer feeds often list each car twice (one entry with
    a VIN, one with vin=null). Dedup by VIN; for VIN-less rows, fall back to a
    (year, mileage, price, trim) content signature and prefer the VIN-bearing copy."""
    out: list[Listing] = []
    seen_vin: set[str] = set()
    seen_content: set[tuple] = set()
    for r in sorted(rows, key=lambda r: 0 if r.vin else 1):  # VIN rows first
        content = (r.year, r.mileage, r.price)  # trim-agnostic: DOM text varies
        if r.vin:
            k = r.vin.upper()
            if k in seen_vin:
                continue
            seen_vin.add(k)
            seen_content.add(content)
            out.append(r)
        else:
            if content in seen_content:
                continue
            seen_content.add(content)
            out.append(r)
    return out


def _maybe_capture(r, captured):
    u = r.url
    if any(
        s in u
        for s in (
            "carscommerce",
            "algolia",
            "/listings",
            "getInventory",
            "inventory",
            "vehicles",
        )
    ):
        try:
            ct = r.headers.get("content-type", "")
            if "json" in ct:
                captured.append(r.text())
        except Exception:
            pass


def _card_to_listing(c: dict, dealer) -> Listing | None:
    short, name, city, platform, _ = dealer
    txt = (c.get("text") or "").replace("\n", " ")
    mpat = re.escape(MODEL).replace("3", r"\s?3")  # 'Mazda3' also matches 'Mazda 3'
    m_year = re.search(r"\b(20[0-2]\d|19\d\d)\b", txt)
    if not m_year or not re.search(mpat, txt, re.I):
        return None
    price = None
    m_price = re.search(r"\$[\s]?(\d{1,3}(?:,\d{3})+)", txt)
    if m_price:
        price = parse_price(m_price.group(1))
    mileage = None
    m_mi = re.search(r"([\d,]{3,})\s*(?:mi|miles)\b", txt, re.I)
    if m_mi:
        mileage = parse_int(m_mi.group(1))
    m_trim = re.search(mpat + r"\s+([A-Za-z0-9\- ]{1,18})", txt, re.I)
    listing = Listing(
        source=f"dealer:{short}",
        listing_id=str(c.get("vin") or c.get("href") or txt[:40]),
        url=c.get("href") or "",
        year=int(m_year.group(0)),
        make=MAKE,
        model=MODEL,
        trim=(m_trim.group(1).strip() if m_trim else ""),
        engine=None,
        mileage=mileage,
        price=price,
        dealer_name=name,
        city=city,
        state="TX",
        zip=None,
        vin=c.get("vin"),
        exterior_color=None,
        transmission=None,
    )
    note_powertrain(listing, None, None, listing.trim)
    return listing


def _add(lst: list, row: Listing | None):
    if row is not None and row.year is not None:
        lst.append(row)


def _safe_close(page):
    try:
        page.context.close()
    except Exception:
        pass


def run(merge: bool = False, quiet: bool = False) -> "pl.DataFrame":
    """Scrape the JS-only/bot-walled dealers in a real browser and return a
    DataFrame. If merge=True, fold the rows into listings.parquet and re-dedupe.
    Importable so scrape.py can auto-run it after the HTTP pass."""
    from playwright.sync_api import sync_playwright

    t0 = time.monotonic()
    log(
        f"Browser scrape of {len(BROWSER_DEALERS)} JS-only/bot-walled dealers "
        f"(HEADLESS={HEADLESS})"
    )
    rows: list[Listing] = []
    blocked: list[str] = []
    box = {"browser": None, "ctx": None}
    with sync_playwright() as p:
        _open_browser(p, box)
        for dealer in BROWSER_DEALERS:
            try:
                got = scrape_dealer(p, box, dealer)
                rows.extend(got)
                if not got:
                    blocked.append(dealer[1])
            except Exception as e:  # noqa: BLE001
                log(f"dealer {dealer[0]} crashed: {type(e).__name__}: {e}")
                blocked.append(dealer[1])
        for closer in (box["ctx"], box["browser"]):
            try:
                closer and closer.close()
            except Exception:
                pass
    log(f"browser fetch complete in {time.monotonic() - t0:.1f}s ({len(rows)} rows)")

    df = build_df(rows)
    df.write_parquet(OUT_PARQUET)
    df.write_csv(OUT_CSV)
    log(f"wrote {df.height} rows -> {OUT_PARQUET}")
    if blocked and HEADLESS:
        log(
            f"NOTE: {len(blocked)} dealer(s) returned 0 (likely DataDome-blocked in "
            f"headless): {', '.join(blocked)}. Re-run with HEADLESS=0 for a visible "
            f"real-Chrome window, which gets through."
        )
    if not quiet:
        print(
            df.select("source", "year", "trim", "mileage", "price", "vin", "city").head(
                20
            )
            if df.height
            else "(no browser rows)"
        )

    if merge and df.height:
        main_df = pl.read_parquet(MAIN_PARQUET)
        merged = _dedupe(pl.concat([main_df, df], how="vertical_relaxed"))
        merged = merged.sort(
            ["source", "price"], descending=[False, False], nulls_last=True
        )
        merged.write_parquet(MAIN_PARQUET)
        merged.write_csv(MAIN_CSV)
        log(
            f"merged into {MAIN_PARQUET}: {main_df.height} + {df.height} "
            f"-> {merged.height} deduped"
        )
    return df


def main() -> None:
    run(merge="--merge" in sys.argv)


if __name__ == "__main__":
    main()
