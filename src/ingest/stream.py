"""Stream data-source records into Kafka: historical backfill and a live polling loop.

Backfill (replays the cached raw files through the same pipeline as live data):
    python -m src.ingest.stream backfill awattar   --start 2019-01-01 --end 2026-11-01
    python -m src.ingest.stream backfill openmeteo --kind archive --start 2019-01-01 --end 2026-12-31
    python -m src.ingest.stream backfill entsoe    --start 2019-01-01 --end 2026-12-02

Live (polls the APIs and publishes new/changed values; Ctrl+C to stop):
    python -m src.ingest.stream live --interval 900
"""
from __future__ import annotations

import argparse
import time
from datetime import datetime, timezone

import pandas as pd

from . import awattar, entsoe, openmeteo
from .config import ENTSOE_FORECAST_COLUMNS, TOPICS
from .producer import make_producer, publish


def backfill_awattar(start: str, end: str) -> int:
    df = awattar.load_prices(start, end)
    n = publish(df, TOPICS["awattar"], ["ts"], source="awattar")
    print(f"-> {n} messages to {TOPICS['awattar']}")
    return n


def backfill_openmeteo(kind: str, start: str, end: str) -> int:
    producer = make_producer()
    topic = TOPICS[f"openmeteo_{kind}"]
    total = 0
    for year in range(int(start[:4]), int(end[:4]) + 1):
        df = openmeteo.to_dataframe(openmeteo.fetch_year(kind, year))
        total += publish(df, topic, ["location", "ts"], source=f"openmeteo_{kind}", producer=producer)
        print(f"   {year}: {len(df)} rows queued")
    producer.flush(120)
    print(f"-> {total} messages to {topic}")
    return total


def backfill_entsoe(start: str, end: str) -> int:
    """Forecasts (key area|ts) and AT prices (key ts) from the ENTSO-E raw cache."""
    producer = make_producer()
    fc = entsoe.load_forecast(start, end)
    n_f = publish(fc, TOPICS["entsoe_forecast"], ["area", "ts"], source="entsoe", producer=producer)
    print(f"   forecast: {n_f} rows queued")
    prices = entsoe.load_prices(start, end)
    n_p = publish(prices, TOPICS["entsoe_prices"], ["ts"], source="entsoe", producer=producer)
    print(f"   prices: {n_p} rows queued")
    if producer.flush(120):
        raise RuntimeError("not all ENTSO-E messages were delivered (is Kafka running?)")
    print(f"-> {n_f} messages to {TOPICS['entsoe_forecast']}, {n_p} to {TOPICS['entsoe_prices']}")
    return n_f + n_p


def _publish_changed(df: pd.DataFrame, topic: str, key_cols: list[str], value_cols: list[str],
                     seen: dict, producer) -> int:
    """Publish only rows whose values differ from the last ones sent (NaN-safe), then remember them."""
    keys = list(df[key_cols].itertuples(index=False, name=None))
    values = [tuple(None if pd.isna(v) else v for v in row)
              for row in df[value_cols].itertuples(index=False, name=None)]
    mask = [seen.get(k) != v for k, v in zip(keys, values)]
    if not any(mask):
        return 0
    n = publish(df[mask], topic, key_cols, source="entsoe", producer=producer)
    seen.update((k, v) for k, v, m in zip(keys, values, mask) if m)
    return n


def _live_entsoe(producer, now: pd.Timestamp, seen_fc: dict, seen_pr: dict) -> str:
    """One ENTSO-E poll (5 requests): yesterday -> day after tomorrow, only new/changed values.

    Tomorrow's load forecast is published before the day-ahead auction, tomorrow's wind/solar
    forecast later in the afternoon (DE-LU), prices after the auction (~13:00 CET).
    A later poll that fills in more columns re-sends the row (newest message wins downstream).
    """
    fc_records, price_records = entsoe.fetch_window(now.floor("D") - pd.Timedelta(days=1),
                                                    now.floor("D") + pd.Timedelta(days=2))
    n_f = _publish_changed(entsoe.to_forecast(fc_records), TOPICS["entsoe_forecast"], ["area", "ts"],
                           ENTSOE_FORECAST_COLUMNS, seen_fc, producer)
    n_p = _publish_changed(entsoe.to_prices(price_records), TOPICS["entsoe_prices"], ["ts"],
                           ["price_eur_mwh"], seen_pr, producer)
    return f"entsoe forecast: {n_f} new/changed  entsoe prices: {n_p} new/changed"


def live(interval: int, once: bool = False) -> None:
    """Poll aWATTar, the Open-Meteo forecast and ENTSO-E every `interval` seconds
    (`once=True`: a single poll, then return; used by `src.pipeline`).

    * Prices: day-ahead prices for tomorrow appear once per day (~13:00 CET);
      only new or changed prices are sent.
    * Forecast: every poll is a new forecast run, sent with `issued_at`, so the
      history of forecasts for the same hour is kept in the stream.
    * ENTSO-E: load and wind/solar forecasts + AT prices; only new or changed values are sent.
    Each source has its own error handling, so one failing API does not stop the others.
    """
    producer = make_producer()
    seen_prices: dict[pd.Timestamp, float] = {}
    seen_entsoe_fc: dict[tuple, tuple] = {}
    seen_entsoe_pr: dict[tuple, tuple] = {}
    if not once:
        print(f"Live mode, polling every {interval}s. Ctrl+C to stop.", flush=True)
    while True:
        now = pd.Timestamp.now(tz="UTC")
        parts = []
        try:
            prices = awattar.to_dataframe(awattar.fetch_range(now.floor("D") - pd.Timedelta(days=1),
                                                              now.floor("D") + pd.Timedelta(days=2)))
            new = prices[[seen_prices.get(ts) != p for ts, p in zip(prices["ts"], prices["price_eur_mwh"])]]
            n_p = publish(new, TOPICS["awattar"], ["ts"], source="awattar", producer=producer) if len(new) else 0
            seen_prices.update(zip(new["ts"], new["price_eur_mwh"]))
            parts.append(f"prices: {n_p} new/changed")
        except Exception as exc:  # keep the loop alive on temporary API/Kafka errors
            parts.append(f"prices error: {exc}")
        try:
            fc = openmeteo.to_dataframe(openmeteo.fetch("forecast"))
            n_f = publish(fc, TOPICS["openmeteo_forecast"], ["location", "ts"], source="openmeteo_forecast",
                          producer=producer, extra={"issued_at": datetime.now(timezone.utc).isoformat()})
            parts.append(f"forecast: {n_f} rows")
        except Exception as exc:
            parts.append(f"forecast error: {exc}")
        try:
            parts.append(_live_entsoe(producer, now, seen_entsoe_fc, seen_entsoe_pr))
        except Exception as exc:
            parts.append(f"entsoe error: {exc}")
        try:
            if producer.flush(60):
                parts.append("warning: not all messages delivered yet (Kafka down?)")
        except Exception as exc:
            parts.append(f"kafka error: {exc}")
        print(f"{now:%Y-%m-%d %H:%M} UTC  " + "  ".join(parts), flush=True)
        if once:
            if any("error" in p for p in parts):
                raise SystemExit("live poll had errors (see above)")
            return
        time.sleep(interval)


def main() -> None:
    ap = argparse.ArgumentParser(description="Publish data-source records to Kafka")
    sub = ap.add_subparsers(dest="cmd", required=True)
    b = sub.add_parser("backfill", help="publish historical data (uses the local raw cache)")
    b.add_argument("source", choices=["awattar", "openmeteo", "entsoe"])
    b.add_argument("--kind", choices=["archive", "historical_forecast"], default="archive")
    b.add_argument("--start", required=True)
    b.add_argument("--end", required=True)
    lv = sub.add_parser("live", help="poll APIs and publish continuously")
    lv.add_argument("--interval", type=int, default=900, help="seconds between polls (default 900)")
    lv.add_argument("--once", action="store_true", help="poll once, then exit")
    args = ap.parse_args()

    if args.cmd == "backfill":
        if args.source == "awattar":
            backfill_awattar(args.start, args.end)
        elif args.source == "entsoe":
            backfill_entsoe(args.start, args.end)
        else:
            backfill_openmeteo(args.kind, args.start, args.end)
    else:
        live(args.interval, once=args.once)


if __name__ == "__main__":
    main()
