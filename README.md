# Used Toyota Camry Listings — DFW Metroplex Dealerships

Scrapes **used Toyota Camry** listings primarily from **car dealerships across
the entire Dallas–Fort Worth (DFW) metroplex**, supplemented by CarMax,
cars.com, and craigslist, and writes the merged result to Parquet/CSV via
Polars.

Dealership inventory is the **primary** target. The scraper is a sibling of
`../mazda3_listings/` and `../civic_listings/` and reuses the latest working
techniques from `mazda3_listings/scrape.py`. All three projects share an
**identical schema**, so their outputs can be concatenated directly.

- **Vehicle:** `make = "Toyota"`, `model = "Camry"`, all trims (L, LE, SE, SE
  Nightshade, XLE, XSE, TRD) and all three powertrains (2.5L I4, 3.5L V6, 2.5L
  Hybrid). Trim and engine are pulled **per listing** — never hardcoded. Engine
  is left **null** when a source doesn't provide it (cars.com cards, craigslist,
  some non-Toyota trade-in feeds) rather than guessed.
- **Year:** no hard filter. Dealership used inventory is naturally recent and
  per-store bounded; cars.com is the only potentially unbounded source and is
  page-capped (see Caveats).
- **Geography:** entire DFW metro. Centered on Dallas (zip `75201`) with a
  **50-mile** radius. CarMax filters by radius server-side; cars.com ignores its
  own distance param, so the metro is enforced **client-side** (TX-metro cities
  kept; out-of-state / ship-to-you padding dropped).

## How to run

```bash
# Reuses the civic_listings venv (do NOT create a new one):
/Users/ibraizqazi/RustWorks/civic_listings/.venv/bin/python scrape.py
```

The run is idempotent: re-executing overwrites `listings.parquet` and
`listings.csv`. Full stdout is teed to `run.log`. The run **never crashes on a
single source** — every dealer/source is wrapped in its own try/except and logged.

### Performance / concurrency

Total runtime ≈ **50 seconds** (was ~16 min when sources were fetched serially).
All four source groups run concurrently (`ThreadPoolExecutor`), and the dealer
group itself fans out across `MAX_WORKERS` (10) — each dealer is a distinct host
with its own `curl_cffi` session, so the pool is fast without hammering anyone
(per-host pagination still sleeps `POLITE_DELAY_S`). cars.com is the long pole
(~43 s; its overlap-stop pagination is inherently sequential) and now overlaps
the rest instead of adding to it. Known-blocked dealers (DealerInspire/DealerOn)
are **fast-failed with a single attempt** (`FASTFAIL_ATTEMPTS`) instead of
burning ~18 s each on the full retry+backoff ladder. The total fetch time is
logged each run as `=== fetch complete in N.Ns ===`.

## Sources & techniques

### 1. Dealer.com / Cox (PRIMARY) — current GET widget feed

Most DFW Toyota franchises run on Dealer.com. The **old**
`POST /api/widget/ws-inv-data/getInventory` is retired. The current path is:

```
GET {host}{inventoryApiURL}?make=Toyota&model=Camry&pageSize=100&start=N
```

where `inventoryApiURL` (e.g.
`/apis/widget/INVENTORY_LISTING_DEFAULT_AUTO_USED:inventory-data-bus1/getInventory`)
is scraped from the used-SRP HTML and paged through. The JSON carries rich
per-vehicle data: `trim`, `attributes.normalEngine` ("3.5L V-6" / "2.5L i-4"),
`normalDriveLine` (FWD), `normalTransmission`, top-level `fuelType`
("Hybrid"/"Gasoline"), `odometer`, `pricing.retailPrice`, `exteriorColor`,
`bodyStyle`, `vin`. No HTML scraping, no per-VDP round trips.

### 2. CarMax (PRIMARY-class superstore) — semi-public JSON API

```
GET https://www.carmax.com/cars/api/search/run
    ?uri=/cars/toyota/camry&zipCode=75201&radius=radius-50&skip=N&take=24
```

The `/cars/toyota/camry` facet path returns **both** "Camry" and "Camry Hybrid"
models, already distance-filtered (`radius-50` keeps DFW-local stock; without it
the API defaults to nationwide). Paginated via `skip`. Items carry
`engineSize`/`engineType`/`cylinders`, `mileage`, `basePrice`, `vin`,
`storeName`/`storeCity`, `transmission`/`driveTrain`. CarMax has ~7 DFW stores
(Plano, Garland, Irving/Texas Stadium, Arlington/Ft. Worth, Hulen Mall, etc.).

### 3. cars.com (supplementary)

`curl_cffi` TLS impersonation with **rotating** browser-impersonation profiles
+ jittered backoff (cars.com intermittently 403s a fixed fingerprint). Each
card's `data-vehicle-details` JSON is decoded in place. Region enforced
client-side (drop `deliveryType` ship-to-you cars, drop non-TX and
beyond-radius cards).

### 4. craigslist Dallas (supplementary)

Static-HTML index, two query variants merged, strict `\bcamry\b` title gate.

## DFW dealers targeted (platform + outcome)

| Dealer (`source` tag) | City | Platform | Outcome (latest run) |
| --- | --- | --- | --- |
| Toyota of Plano (`dealer:toyota-of-plano`) | Plano | Dealer.com | **Worked — 10 Camry** |
| Toyota of Dallas (`dealer:toyota-of-dallas`) | Dallas | Dealer.com | **Worked — 5** |
| Toyota of Richardson (`dealer:toyota-of-richardson`) | Richardson | Dealer.com | **Worked — 28** |
| Pat Lobb Toyota of McKinney (`dealer:pat-lobb-toyota-mckinney`) | McKinney | Dealer.com | **Worked — 20** |
| Texas Toyota of Grapevine (`dealer:texas-toyota-grapevine`) | Grapevine | Dealer.com | **Worked — 18** |
| Vandergriff Toyota (`dealer:vandergriff-toyota`) | Arlington | Dealer.com | **Worked — 14** |
| Freeman Toyota (`dealer:freeman-toyota`) | Hurst | Dealer.com | **Worked — 4** |
| Toyota of Denton (`dealer:toyota-of-denton`) | Denton | DealerOn | Skipped (JS-only SRP; API not in static HTML) |
| Lone Star Toyota of Lewisville (`dealer:lonestar-toyota-lewisville`) | Lewisville | DealerOn | Skipped (JS-only SRP; API not in static HTML) |
| Toyota of Irving (`dealer:toyota-of-irving`) | Irving | DealerInspire | **Blocked** (Akamai/Imperva 403 block page) |
| Toyota of Rockwall (`dealer:toyota-of-rockwall`) | Rockwall | DealerInspire | **Blocked** (Akamai/Imperva 403 block page) |
| David McDavid Honda of Frisco (`dealer:david-mcdavid-honda-frisco`) | Frisco | Dealer.com | Worked — 6 (Camry trade-ins) |
| AutoNation Ford Frisco (`dealer:autonation-ford-frisco`) | Frisco | Dealer.com | Worked — 2 |
| Crest Nissan of Frisco (`dealer:crest-nissan-frisco`) | Frisco | Dealer.com | Worked — 0 in stock |
| Kia of Frisco (`dealer:kia-of-frisco`) | Frisco | Dealer.com | Worked — 2 |
| **CarMax** (`carmax`) | metro-wide | CarMax JSON API | **Worked — 55** |
| cars.com (`cars.com`) | metro-wide | cars.com | Worked — 442 collected |
| craigslist (`craigslist`) | Dallas | craigslist | Worked — 66 |

**9 of 11 DFW Toyota franchises worked via Dealer.com** (Plano, Dallas,
Richardson, McKinney, Grapevine, Vandergriff/Arlington, Freeman/Hurst — plus the
two DealerInspire stores blocked). 109 raw dealer Camrys collected across all
Dealer.com stores.

### Notes on the dealers we couldn't pull

- **Toyota of Irving & Toyota of Rockwall (DealerInspire):** every request to
  these two domains returns a ~237 KB Akamai/Imperva block page (HTTP 403, or a
  404 decoy). Unlike the Mazda DI stores in the sibling project, these do **not**
  expose an Algolia key in static HTML — the entire edge is bot-walled. Logged
  per-run and skipped; never crashes the run.
- **Toyota of Denton & Lone Star Toyota of Lewisville (DealerOn):** the SRP
  loads (HTTP 200) but the inventory is fetched by a client-side XHR whose
  endpoint isn't in the static HTML (the legacy `cosmos/srp/vehicles/...` path
  now 404s). Capturing it would require a headless browser (Playwright) — out of
  scope. Their Camrys are largely covered via cars.com syndication anyway.
- **AutoNation USA / autonation.com:** Akamai-403 (confirmed by probe); the
  per-store Dealer.com feeds (e.g. AutoNation Ford Frisco) are the supported
  path. Skipped.
- **Carvana / DriveTime:** heavy anti-bot + JS-rendered; not attempted (see the
  task brief). Skipped.
- **autotrader (Akamai), cargurus (DataDome), edmunds (403):** documented
  hard-blockers — not attempted.

## Merge, dedupe & collision policy

All sources are assembled into one Polars DataFrame and deduped by **VIN**
(case-insensitive). Rows without a VIN fall back to `(source, listing_id)` and
are never collapsed against each other.

Dealers heavily syndicate the same VIN to cars.com (which has **no** engine
field), so the collision tiebreak prefers, in order:

1. the most authoritative **source** — dealer feed > CarMax > cars.com > craigslist;
2. the most-complete row (most non-null rich columns);
3. the lowest price.

This keeps the dealer copy (with trim + engine + drivetrain) over the
engine-less cars.com copy of the same car. (Without it, ~95 dealer Camrys would
collapse into their engine-less cars.com twins.)

## Outputs

- `listings.parquet` — canonical Polars output
- `listings.csv` — same data, easy to eyeball
- `run.log` — captured stdout from the most recent run

### Current counts (latest run)

| Metric | Value |
| --- | --- |
| **Total rows (deduped)** | **546** |
| Fetch time | **≈ 48 s** (concurrent, 27 dealer feeds) |
| cars.com | 453 collected |
| craigslist | 67 |
| CarMax | 56 |
| Dealerships (Dealer.com, **27 all-brand stores**) | 138 |
| Price range | $400 – $159,000 (median ~**$24,500**) |
| Mileage range | 10 – 247,149 mi |
| Year range | 1994 – 2026 (concentrated 2018–2026) |

**Dealer roster (June 2026):** expanded to **27 confirmed Dealer.com stores across
9 brands** — Camrys are queried at every store as trade-ins, not just Toyota lots.
Toyota ×8 (incl. Sport City Toyota), Honda ×8 (Vandergriff, Honda of Fort Worth,
Rusty Wallis, McDavid Frisco, Lute Riley, Burleson, AutoNation Lewisville, Honda of
Denton), plus Norm Reeves Mazda, Eckert/Huffines/Vandergriff Hyundai, Grand Prairie
& AutoNation Ford, Moritz Chevrolet, Trophy & Crest Nissan, Kia of Frisco, Southwest
Kia. DFW dealers not on Dealer.com (Five Star Ford, Classic Chevrolet, Grubbs, Don
Davis, Hiley GMC/VW, AutoNation CDJR, Huffines Chevy/CJDR/Subaru, …) are bot-walled
here but their Camry trade-ins still arrive via cars.com, so effective coverage is 40+.
A per-attempt `DEALER_SRP_TIMEOUT` (12 s) keeps one hung host from stalling the pool.

**Powertrain breakdown** (derivable rows; side-channel, not a schema column):
≈ 90 I4 (2.5L) · 59 Hybrid · 12 V6 (3.5L) · rest unknown (cars.com/craigslist
rows lack an engine field). Hybrids are detected via `fuelType` / engine text /
trim, so they're flagged even when the displacement is the same 2.5L.

Counts drift run-to-run with live inventory; the table above is from the latest
concurrent run. The deal-ranking analysis lives in `best_deals.py`.

**Trim breakdown:** SE ≈ 198 · LE ≈ 163 · XSE ≈ 92 · XLE ≈ 43 · TRD ≈ 8 ·
SE Nightshade ≈ 2 · L ≈ 5 · unspecified ≈ 23.

(Aggregator counts drift run-to-run as inventory turns over.)

## Schema (identical to the sibling projects)

| Column | Type | Nullable | Notes |
| --- | --- | --- | --- |
| source | Utf8 |  | `"cars.com"`, `"craigslist"`, `"carmax"`, or `"dealer:<short>"` |
| listing_id | Utf8 |  | cars.com listing id, craigslist post id, CarMax stock #, or Dealer.com uuid |
| url | Utf8 |  | absolute URL (dealer rows link to the VDP) |
| year | Int16 | y | model year (null on rare title-less rows) |
| make | Utf8 |  | `"Toyota"` |
| model | Utf8 |  | `"Camry"` (Camry Hybrid normalized to Camry; hybrid noted in powertrain side-channel) |
| trim | Utf8 |  | raw trim, e.g. `"SE"`, `"XSE"`, `"TRD V6"`, `"SE Nightshade"` |
| engine | Utf8 | **y** | e.g. `"3.5L V-6"`, `"2.5L i-4"`, `"2.5L 4-cyl"`; **null** when the source omits it |
| mileage | Int32 | y | null on craigslist (not on the static index) |
| price | Float64 | y | 0 / "call for price" → null |
| dealer_name | Utf8 | y | private sellers null; dealer/CarMax rows carry the store name |
| city | Utf8 |  | dealer rows use the store city; CarMax uses `storeCity` |
| state | Utf8 |  | `"TX"` |
| zip | Utf8 | y |  |
| vin | Utf8 | y | null for craigslist; present elsewhere (primary dedupe key) |
| exterior_color | Utf8 | y |  |
| transmission | Utf8 | y | drivetrain (FWD/AWD) appended, e.g. `"Automatic FWD"` |
| scraped_at | Datetime[us, UTC] |  | one timestamp per run |

## Caveats

- **cars.com pagination cap:** `CARS_MAX_PAGES = 20` (≈ 480 cards) to bound the
  one potentially-unbounded source. The metro had ~440 Camrys within 50 mi at
  scrape time, well under the cap (the run stopped naturally when no new cards
  appeared). Dealer feeds and CarMax are per-store/radius bounded and uncapped.
- **Region filter drops:** cars.com ignores `maximum_distance`; the latest run
  dropped ~40 ship-to-you and ~24 out-of-region/out-of-state cards client-side.
- **Engine nulls are intentional:** cars.com cards and craigslist have no engine
  field; some non-Toyota trade-in feeds (e.g. McDavid Honda) omit `normalEngine`.
  Per spec, engine is left null rather than guessed. CarMax + Toyota Dealer.com
  feeds populate it.
- **DealerInspire / DealerOn Toyota stores** (Irving, Rockwall, Denton,
  Lewisville) need a headless browser to extract inventory; recorded and skipped.
- A source returning **zero** rows (e.g. Crest Nissan had no Camry in stock) is
  logged and never aborts the run.

Adding another Dealer.com dealer is a one-line entry in `DEALER_SITES` in
`scrape.py`.
