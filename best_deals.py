"""Rank Camry listings by value: predict a fair price from year/mileage/trim/
powertrain via log-linear OLS, then surface cars priced furthest below prediction."""
import numpy as np
import polars as pl

CUR_YEAR = 2026
df = pl.read_parquet("/Users/ibraizqazi/RustWorks/camry_listings/listings.parquet")

# --- clean to a comparable, real-market set ---
df = df.filter(
    pl.col("price").is_not_null()
    & pl.col("mileage").is_not_null()
    & (pl.col("price").is_between(6_000, 60_000))   # drop $400 errors & luxury/data outliers
    & (pl.col("mileage").is_between(1_000, 220_000))
    & (pl.col("year") >= 2012)
)

trim_rank = {"L": 0, "LE": 1, "SE": 2, "SE NIGHTSHADE": 2, "XLE": 3, "XSE": 4, "TRD": 4}

def feats(row):
    trim = (row["trim"] or "").upper()
    eng = (row["engine"] or "").upper()
    base = trim.replace(" V6", "").replace(" HYBRID", "").replace(" NIGHTSHADE", " NIGHTSHADE").strip()
    rank = next((v for k, v in trim_rank.items() if base.startswith(k)), 1)
    v6 = 1 if ("V6" in trim or "3.5" in eng or "V6" in eng) else 0
    hybrid = 1 if ("HYBRID" in trim or "HYBRID" in eng or "HYBRID" in (row["transmission"] or "").upper()) else 0
    age = CUR_YEAR - row["year"]
    return age, row["mileage"] / 10_000, rank, v6, hybrid

rows = df.to_dicts()
X, y = [], []
for r in rows:
    age, mi, rank, v6, hyb = feats(r)
    X.append([1, age, age**2, mi, mi**2, rank, v6, hyb])
    y.append(np.log(r["price"]))
X, y = np.array(X, float), np.array(y, float)

beta, *_ = np.linalg.lstsq(X, y, rcond=None)
pred_log = X @ beta
resid = y - pred_log                       # negative = priced below model
pred_price = np.exp(pred_log)
actual = np.array([r["price"] for r in rows], float)
pct_below = (pred_price - actual) / pred_price * 100

out = df.with_columns(
    pl.Series("predicted", np.round(pred_price).astype(int)),
    pl.Series("pct_below", np.round(pct_below, 1)),
    pl.Series("savings", np.round(pred_price - actual).astype(int)),
)

r2 = 1 - np.var(resid) / np.var(y)
print(f"n={len(rows)} comparable listings | log-price model R^2 = {r2:.2f}\n")

cols = ["pct_below", "savings", "year", "trim", "engine", "mileage", "price",
        "predicted", "source", "dealer_name", "city", "url"]

solid = out.filter(pl.col("pct_below").is_between(8, 40)).sort("pct_below", descending=True)
toogood = out.filter(pl.col("pct_below") > 40).sort("pct_below", descending=True)

print("=== BEST DEALS (8-40% below predicted fair price) ===")
print(solid.select(cols).head(15))
print(f"\n=== TOO-GOOD-TO-BE-TRUE (>40% below — verify title/accident history) : {len(toogood)} ===")
print(toogood.select(cols).head(8))
