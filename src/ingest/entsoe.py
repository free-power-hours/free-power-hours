"""Source 3: ENTSO-E Transparency Platform - TSO day-ahead forecasts and day-ahead prices.

Usage from the command line (from the project root):
    python -m src.ingest.entsoe --start 2019-01-01 --end 2026-12-02
    python -m src.ingest.entsoe --kind prices --start 2024-01-01 --end 2025-01-01

What we fetch (request parameters in `config.ENTSOE_KINDS`):

| kind                  | document      | areas      | content                                   |
|-----------------------|---------------|------------|-------------------------------------------|
| `load_forecast`       | A65, proc A01 | AT, DE_LU  | day-ahead total load forecast             |
| `wind_solar_forecast` | A69, proc A01 | AT, DE_LU  | day-ahead solar / wind on- & offshore     |
| `prices`              | A44           | AT         | day-ahead prices (cross-check for aWATTar) |

One request per kind, area and calendar year (UTC; the API allows max. one year per request),
cached as data/raw/entsoe/<kind>/<area>/<year>.json: the XML text exactly as received, inside
the usual JSON wrapper. The security token is a query parameter; it is never stored in the
cache or printed. The full history 2019-today is 5 x 8 = 40 requests.

The XML holds one or more <TimeSeries> with <Period>s of numbered <Point>s. `parse()` turns
them into one row per time slot (15 or 60 min, UTC); `to_forecast()` / `to_prices()` aggregate
to hourly means, the resolution of every other source in this project.
"""
from __future__ import annotations

import argparse
import json
import re
import xml.etree.ElementTree as ET
from datetime import datetime, timezone

import pandas as pd

from .config import (ENTSOE_AREAS, ENTSOE_FORECAST_COLUMNS, ENTSOE_HISTORY_START, ENTSOE_KINDS,
                     ENTSOE_PSR_COLUMNS, ENTSOE_TOKEN, ENTSOE_URL, RAW_DIR)
from .http import get_text

CACHE_DIR = RAW_DIR / "entsoe"
NO_DATA = "999"          # Acknowledgement reason code: "No matching data found"
PRICE_SEQUENCE = "1"     # A44 has two price series for AT; sequence 1 is the coupled day-ahead auction
SLOT_COLUMNS = ["series", "ts", "value", "resolution_min"]


def _utc(ts: str | pd.Timestamp) -> pd.Timestamp:
    """Parse to a UTC timestamp; naive input is interpreted as UTC."""
    ts = pd.Timestamp(ts)
    return ts.tz_localize("UTC") if ts.tzinfo is None else ts.tz_convert("UTC")


# ---------------------------------------------------------------------------
# Fetching (raw zone)
# ---------------------------------------------------------------------------
def build_params(kind: str, area: str, start: str | pd.Timestamp, end: str | pd.Timestamp) -> dict:
    """Query parameters for [start, end) WITHOUT the token (safe to store and print)."""
    spec = ENTSOE_KINDS[kind]
    params = dict(spec["params"])
    for name in spec["area_params"]:
        params[name] = ENTSOE_AREAS[area]
    params["periodStart"] = _utc(start).strftime("%Y%m%d%H%M")   # API format yyyyMMddHHmm, UTC
    params["periodEnd"] = _utc(end).strftime("%Y%m%d%H%M")
    return params


def fetch(kind: str, area: str, start: str | pd.Timestamp, end: str | pd.Timestamp) -> dict:
    """One raw API call for [start, end), wrapped with metadata (the token is not part of it)."""
    if not ENTSOE_TOKEN:
        raise RuntimeError("ENTSOE_TOKEN is not set (copy .env.example to .env and add the token)")
    params = build_params(kind, area, start, end)
    xml = get_text(ENTSOE_URL, params={**params, "securityToken": ENTSOE_TOKEN},
                   secret_params=("securityToken",))
    return {
        "source": f"entsoe_{kind}",
        "fetched_at": datetime.now(timezone.utc).isoformat(),
        "area": area,
        "params": params,
        "payload": xml,
    }


def fetch_year(kind: str, area: str, year: int, refresh: bool = False) -> dict:
    """Fetch one calendar year (UTC) for one kind and area, using the local cache when available."""
    path = CACHE_DIR / kind / area / f"{year}.json"
    current_year = datetime.now(timezone.utc).year
    if path.exists() and not refresh and year != current_year:
        cached = json.loads(path.read_text(encoding="utf-8"))
        # A file fetched during its own year stops at that day: only a fetch at least a week
        # after the year ended is complete (the weather archive lags ~5 days). Otherwise fetch
        # again (once, then the cache is final).
        if datetime.fromisoformat(cached["fetched_at"]) >= datetime(year + 1, 1, 8, tzinfo=timezone.utc):
            return cached

    record = fetch(kind, area, f"{year}-01-01", f"{year + 1}-01-01")
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(record), encoding="utf-8")
    return record


def fetch_history(kind: str, start: str, end: str, areas: list[str] | None = None,
                  refresh: bool = False) -> list[dict]:
    """Raw records for all areas of `kind` and all years touching [start, end)."""
    first, last = _utc(start).year, (_utc(end) - pd.Timedelta(seconds=1)).year
    current = datetime.now(timezone.utc).year
    records = []
    for area in areas or ENTSOE_KINDS[kind]["areas"]:
        for year in range(first, last + 1):
            cached = (CACHE_DIR / kind / area / f"{year}.json").exists()
            print(f"ENTSO-E {kind} {area} {year}: {'cache' if cached and not refresh and year != current else 'API'}")
            records.append(fetch_year(kind, area, year, refresh=refresh))
    return records


def fetch_window(start: str | pd.Timestamp, end: str | pd.Timestamp) -> tuple[list[dict], list[dict]]:
    """Live: all kinds and areas for a short window, not cached. Returns (forecast records, price records)."""
    forecast = [fetch(kind, area, start, end)
                for kind in ("load_forecast", "wind_solar_forecast") for area in ENTSOE_KINDS[kind]["areas"]]
    prices = [fetch("prices", area, start, end) for area in ENTSOE_KINDS["prices"]["areas"]]
    return forecast, prices


# ---------------------------------------------------------------------------
# Parsing: XML -> one row per time slot
# ---------------------------------------------------------------------------
def _resolution_minutes(text: str) -> int:
    """ISO-8601 duration of one slot (PT15M, PT30M, PT60M, PT1H) in minutes."""
    m = re.fullmatch(r"PT(\d+)([MH])", text.strip())
    if not m:
        raise ValueError(f"unsupported resolution {text!r}")
    return int(m.group(1)) * (60 if m.group(2) == "H" else 1)


def parse(xml: str) -> pd.DataFrame:
    """All points of one ENTSO-E XML document: columns series, ts (UTC), value, resolution_min.

    * `series` = what the values are: `load` (A65), the production type `B16`/`B18`/`B19` (A69)
      or `price_seq<n>` (A44, n = classification sequence).
    * Position p of a Period starting at `start` is the slot `start + (p - 1) * resolution`.
      All times in the XML are UTC, so daylight saving time needs no special handling
      (a 23 h / 25 h local day is simply a shorter / longer UTC period).
    * Curve type A03 ("variable sized block") omits points whose value does not change:
      a point is valid until the next given position or the end of the period -> fill forward.
      Curve type A01 lists every point; a missing position stays missing.
    * An Acknowledgement document with reason code 999 means "no data" -> empty result.
    """
    root = ET.fromstring(xml)
    ns = {"d": root.tag[1:].split("}")[0]} if root.tag.startswith("{") else {"d": ""}
    doc_name = root.tag.split("}")[-1]
    if doc_name == "Acknowledgement_MarketDocument":
        code = root.findtext("d:Reason/d:code", "", ns)
        if code == NO_DATA:
            return pd.DataFrame(columns=SLOT_COLUMNS)
        raise ValueError(f"ENTSO-E error {code}: {root.findtext('d:Reason/d:text', '', ns)}")

    doc_type = root.findtext("d:type", "", ns)
    frames = []
    for series_el in root.iterfind("d:TimeSeries", ns):
        curve = series_el.findtext("d:curveType", "A01", ns)
        if doc_type == "A44":
            seq = series_el.findtext("d:classificationSequence_AttributeInstanceComponent.position", "1", ns)
            series = f"price_seq{seq}"
        elif doc_type == "A69":
            series = series_el.findtext("d:MktPSRType/d:psrType", "", ns)
        else:
            series = "load"
        for period in series_el.iterfind("d:Period", ns):
            start = _utc(period.findtext("d:timeInterval/d:start", namespaces=ns))
            end = _utc(period.findtext("d:timeInterval/d:end", namespaces=ns))
            res = _resolution_minutes(period.findtext("d:resolution", namespaces=ns))
            n_slots = int((end - start) / pd.Timedelta(minutes=res))
            points = {}
            for point in period.iterfind("d:Point", ns):
                value = point.findtext("d:quantity", None, ns) or point.findtext("d:price.amount", None, ns)
                points[int(point.findtext("d:position", namespaces=ns))] = float(value)
            positions = sorted(points)
            if curve == "A03":   # each value holds until the next given position / the period end
                bounds = positions[1:] + [n_slots + 1]
                expanded = {p: points[pos] for pos, nxt in zip(positions, bounds) for p in range(pos, nxt)}
            else:
                expanded = points
            pos = pd.Series(list(expanded), dtype="int64")
            frames.append(pd.DataFrame({
                "series": series,
                "ts": start + pd.to_timedelta((pos - 1) * res, unit="min"),
                "value": list(expanded.values()),
                "resolution_min": res,
            }))
    frames = [f for f in frames if len(f)]
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=SLOT_COLUMNS)


def _slots(records: list[dict] | dict) -> pd.DataFrame:
    """Parse several records into slots with an `area` column; later records win on overlaps."""
    if isinstance(records, dict):
        records = [records]
    frames = [parse(rec["payload"]).assign(area=rec["area"]) for rec in records]
    frames = [f for f in frames if len(f)]
    if not frames:
        return pd.DataFrame(columns=["area", *SLOT_COLUMNS])
    df = pd.concat(frames, ignore_index=True)
    # A44 returns whole delivery days, so consecutive yearly requests overlap by a few hours
    return df.drop_duplicates(["area", "series", "ts"], keep="last")


def _hourly(slots: pd.DataFrame) -> pd.DataFrame:
    """Mean over the slots of each UTC hour (4 x 15 min, or 1 x 60 min).

    Only hours whose slots cover the full 60 minutes are kept: the mean of 2 of 4 quarter-hours
    would look like a normal hourly value but is not one (stays a gap, like the DST-end hours).
    Rounded to 4 decimals: the mean of four 2-decimal values is exact at 4 decimals, the rest
    is floating-point noise (218.16000000000003).
    """
    slots = slots.assign(hour=slots["ts"].dt.floor("h"))
    hourly = (slots.groupby(["area", "series", "hour"], as_index=False)
                   .agg(value=("value", "mean"), resolution_min=("resolution_min", "min"),
                        covered_min=("resolution_min", "sum"))
                   .rename(columns={"hour": "ts"}))
    hourly = hourly[hourly["covered_min"] == 60].drop(columns="covered_min")
    hourly["value"] = hourly["value"].round(4)
    return hourly


# ---------------------------------------------------------------------------
# Tidy tables
# ---------------------------------------------------------------------------
def to_forecast(records: list[dict] | dict) -> pd.DataFrame:
    """Load and wind/solar forecast records -> one row per (area, ts): hourly means in MW.

    Columns that an area does not have (AT has no offshore wind) are null.
    """
    slots = _slots(records)
    series_to_col = {"load": "load_forecast_mw", **ENTSOE_PSR_COLUMNS}
    slots = slots[slots["series"].isin(series_to_col)].assign(series=lambda d: d["series"].map(series_to_col))
    cols = ["area", "ts", *ENTSOE_FORECAST_COLUMNS]
    if slots.empty:
        return pd.DataFrame(columns=cols)
    wide = _hourly(slots).pivot_table(index=["area", "ts"], columns="series", values="value", aggfunc="first")
    wide = wide.reindex(columns=ENTSOE_FORECAST_COLUMNS).reset_index()
    wide.columns.name = None
    return wide[cols].dropna(how="all", subset=ENTSOE_FORECAST_COLUMNS).sort_values(["area", "ts"]).reset_index(drop=True)


def to_prices(records: list[dict] | dict, sequence: str = PRICE_SEQUENCE) -> pd.DataFrame:
    """Price records -> hourly prices in EUR/MWh (same columns as aWATTar).

    Since the day-ahead market moved to 15-minute products (1 Oct 2025) the hourly price is the
    mean of the four quarter-hour prices; `resolution_min` is the native resolution (15 or 60).
    """
    slots = _slots(records)
    slots = slots[slots["series"] == f"price_seq{sequence}"]
    cols = ["ts", "ts_end", "price_eur_mwh", "resolution_min"]
    if slots.empty:
        return pd.DataFrame(columns=cols)
    hourly = _hourly(slots).rename(columns={"value": "price_eur_mwh"})
    hourly["ts_end"] = hourly["ts"] + pd.Timedelta(hours=1)
    hourly["resolution_min"] = hourly["resolution_min"].astype(int)
    return hourly[cols].sort_values("ts").reset_index(drop=True)


def _between(df: pd.DataFrame, start: str, end: str) -> pd.DataFrame:
    return df[(df["ts"] >= _utc(start)) & (df["ts"] < _utc(end))].reset_index(drop=True)


def load_forecast(start: str, end: str, refresh: bool = False) -> pd.DataFrame:
    """Convenience: hourly load + wind/solar forecast for [start, end), all areas (fetches/caches whole years)."""
    records = (fetch_history("load_forecast", start, end, refresh=refresh)
               + fetch_history("wind_solar_forecast", start, end, refresh=refresh))
    return _between(to_forecast(records), start, end)


def load_prices(start: str, end: str, refresh: bool = False) -> pd.DataFrame:
    """Convenience: hourly AT day-ahead prices for [start, end) (fetches/caches whole years)."""
    return _between(to_prices(fetch_history("prices", start, end, refresh=refresh)), start, end)


def main() -> None:
    ap = argparse.ArgumentParser(description="Fetch ENTSO-E forecasts and prices into data/raw/entsoe")
    ap.add_argument("--start", default=ENTSOE_HISTORY_START, help="YYYY-MM-DD (inclusive)")
    ap.add_argument("--end", required=True, help="YYYY-MM-DD (exclusive)")
    ap.add_argument("--kind", choices=["forecast", "prices", "all"], default="all")
    ap.add_argument("--refresh", action="store_true", help="ignore cache")
    args = ap.parse_args()
    if args.kind in ("forecast", "all"):
        fc = load_forecast(args.start, args.end, refresh=args.refresh)
        for area, g in fc.groupby("area"):
            print(f"forecast {area}: {len(g)} hours {g['ts'].min()} -> {g['ts'].max()}, "
                  f"non-null: {g[ENTSOE_FORECAST_COLUMNS].notna().sum().to_dict()}")
    if args.kind in ("prices", "all"):
        pr = load_prices(args.start, args.end, refresh=args.refresh)
        print(f"prices AT: {len(pr)} hours {pr['ts'].min()} -> {pr['ts'].max()}")


if __name__ == "__main__":
    main()
