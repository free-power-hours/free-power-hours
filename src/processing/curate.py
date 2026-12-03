"""Spark batch job: MongoDB -> quality checks -> cleaned, joined Parquet tables in data/curated/.

    python -m src.processing.curate          (from the project root, inside the dev container)

Tables (all hourly, `ts` = start of the hour in UTC, partitioned by UTC `year`):

* `prices/`                 clean day-ahead prices + Vienna calendar columns + price window columns
* `weather_archive_hourly/` actual weather (ERA5 archive), one row per hour, per-location and
                            DE/AT aggregate columns, joined with the price -> exploratory analysis
* `training/`               `weather_features()` on the historical forecasts + price + label -> ML
                            (weather-only model; unchanged by the grid forecasts below)
* `grid_forecast/`          ENTSO-E day-ahead load and wind/solar forecasts (AT, DE-LU), wide,
                            one row per hour -> D+1 model features (`src.features.grid_features`)
* `quality_report.parquet`  one row per data quality check (`quality.summary()`)

The tables are a snapshot: re-running the job rebuilds them completely from MongoDB.
Column documentation: docs/data-contract.md, section "Curated Parquet tables".
"""
from __future__ import annotations

import time
from pathlib import Path

import pandas as pd
from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from ..features import (AT_SOLAR, DE_SOLAR, DE_WIND, GRID_COLUMNS, GRID_LOAD_COLUMNS, GRID_RENEWABLE_COLUMNS,
                        LOCAL_TZ, WEATHER_VARS, align_to_price_hour, holiday_dates, pivot_grid,
                        weather_features)
from ..ingest.config import CURATED_DIR, LOCATIONS
from ..storage.mongo import WEATHER_ARCHIVE, WEATHER_HISTORICAL_FORECAST, get_spark_with_mongo
from . import quality
from .sources import read_entsoe_forecast, read_prices, read_weather

HOUR = 3600
LOCS = list(LOCATIONS)
AT_LOCS = [loc for loc, (country, *_) in LOCATIONS.items() if country == "AT"]
DE_LOCS = [loc for loc, (country, *_) in LOCATIONS.items() if country == "DE"]
# Short per-location suffixes, the same as in src/features.py (munich_rad, husum_wind, ...)
SUFFIX = {"shortwave_radiation": "rad", "wind_speed_100m": "wind", "temperature_2m": "temp", "cloud_cover": "cloud"}


# ---------------------------------------------------------------------------
# Prices
# ---------------------------------------------------------------------------
def clean_prices(raw: DataFrame) -> DataFrame:
    """One clean row per UTC hour with Vienna calendar columns and price window columns.

    Cleaning: newest version per `ts` (data contract upsert rule; MongoDB already enforces
    it, this keeps the job correct for any input), only 60-minute intervals, no null prices.
    Outliers are NOT removed: the quality checks show they are real auction results
    (2022 energy crisis, -500 floor in July 2023) and exactly the hours the project is about.
    """
    latest = (raw.groupBy("ts").agg(*[F.max_by(c, "ingested_at").alias(c)
                                      for c in ["ts_end", "price_eur_mwh", "resolution_min"]]))
    clean = latest.filter((F.col("resolution_min") == 60) & F.col("price_eur_mwh").isNotNull())
    return clean.transform(_calendar).transform(_price_windows).select(
        "ts", "ts_end", "price_eur_mwh", "is_negative", "local_time", "local_date", "hour", "weekday",
        "month", "weekend", "holiday_at", "holiday_de", "price_day_mean_eur_mwh", "price_rank_in_day",
        "price_avg_24h_eur_mwh", "price_same_hour_last_week_eur_mwh", "year")


def _calendar(df: DataFrame) -> DataFrame:
    """Vienna local time columns (for analysis only; `ts` stays the UTC key) and the UTC year."""
    local = F.from_utc_timestamp("ts", LOCAL_TZ)
    local_date = F.to_date(local)
    return (df.withColumn("is_negative", F.col("price_eur_mwh") <= 0)   # same definition as the ML label
              # timestamp_ntz = wall-clock time without zone, so pandas does not mistake it for UTC
              .withColumn("local_time", local.cast("timestamp_ntz"))
              .withColumn("local_date", local_date)
              .withColumn("hour", F.hour(local))
              .withColumn("weekday", F.weekday(local))   # 0 = Monday ... 6 = Sunday (as in src/features.py)
              .withColumn("month", F.month(local))
              .withColumn("weekend", F.col("weekday") >= 5)
              .withColumn("holiday_at", local_date.isin(holiday_dates("AT")))
              .withColumn("holiday_de", local_date.isin(holiday_dates("DE")))
              .withColumn("year", F.year("ts")))


def _price_windows(df: DataFrame) -> DataFrame:
    """Window functions on the price series (for analysis and the naive ML baseline).

    * per local day (partitionBy local_date): daily mean and rank of the hour, 1 = cheapest
      -> "the cheapest N hours of the day" for the savings analysis
    * over time (rangeBetween on epoch seconds, so a missing hour can never shift the window):
      trailing 24 h mean, and the price exactly 168 h earlier = the "same hour last week"
      baseline from the project plan (null in the first week)
    """
    t = F.col("ts").cast("long")
    day = Window.partitionBy("local_date")
    last_24h = Window.orderBy(t).rangeBetween(-23 * HOUR, 0)
    week_ago = Window.orderBy(t).rangeBetween(-168 * HOUR, -168 * HOUR)
    return (df.withColumn("price_day_mean_eur_mwh", F.avg("price_eur_mwh").over(day))
              .withColumn("price_rank_in_day", F.rank().over(day.orderBy("price_eur_mwh")))
              .withColumn("price_avg_24h_eur_mwh", F.avg("price_eur_mwh").over(last_24h))
              .withColumn("price_same_hour_last_week_eur_mwh", F.first("price_eur_mwh").over(week_ago)))


# ---------------------------------------------------------------------------
# Weather archive (exploration)
# ---------------------------------------------------------------------------
def wide_weather(wx: DataFrame) -> DataFrame:
    """Long weather (location x hour) -> one row per hour with per-location and aggregate columns.

    Same rules as `weather_features()`: newest message per key, radiation aligned to the price
    hour (`align_to_price_hour`), and only hours where all
    10 locations delivered the 4 model variables (counted with a window over `ts`). Column
    names match the feature table (munich_rad, husum_wind, ...), so EDA findings carry over.
    """
    latest = align_to_price_hour(
        wx.groupBy("location", "ts").agg(*[F.max_by(v, "ingested_at").alias(v) for v in WEATHER_VARS]))
    usable = latest.filter(F.col("location").isin(LOCS)).dropna(subset=WEATHER_VARS)
    complete = (usable.withColumn("n_locations", F.count("*").over(Window.partitionBy("ts")))
                      .filter(F.col("n_locations") == len(LOCS)))
    wide = complete.groupBy("ts").pivot("location", LOCS).agg(
        *[F.first(v).alias(s) for v, s in SUFFIX.items()])
    # pivot names columns <location>_<alias>; reorder: location by location
    per_loc = [f"{loc}_{s}" for loc in LOCS for s in SUFFIX.values()]

    def mean(cols: list[str]):
        return sum(F.col(c) for c in cols) / len(cols)
    return wide.select(
        "ts", *per_loc,
        sum(F.col(c) for c in DE_SOLAR).alias("de_solar_sum"),
        mean(DE_WIND).alias("de_wind_mean"),
        sum(F.col(c) for c in AT_SOLAR).alias("at_solar_sum"),
        mean([f"{loc}_wind" for loc in AT_LOCS]).alias("at_wind_mean"),
        mean([f"{loc}_temp" for loc in DE_LOCS]).alias("de_temp_mean"),
        mean([f"{loc}_temp" for loc in AT_LOCS]).alias("at_temp_mean"))


def weather_archive_hourly(archive: DataFrame, prices: DataFrame) -> DataFrame:
    """Actual weather per hour joined with the clean price (inner join: hours with both)."""
    price_cols = ["price_eur_mwh", "is_negative", "local_time", "local_date", "hour", "weekday", "month",
                  "weekend", "holiday_at", "holiday_de", "year"]
    return wide_weather(archive).join(prices.select("ts", *price_cols), "ts")


# ---------------------------------------------------------------------------
# Training table (ML)
# ---------------------------------------------------------------------------
def training_table(historical_forecast: DataFrame, prices: DataFrame) -> DataFrame:
    """Model features from the *historical forecasts* (what was predicted back then, as in
    live use) joined with the price. `label` = 1.0 if price <= 0 (classification),
    `price_eur_mwh` stays for regression. Feature columns: everything except
    ts, price_eur_mwh, label and year (`numeric_feature_cols()` + `CALENDAR`).
    """
    return (weather_features(historical_forecast)
            .join(prices.select("ts", "price_eur_mwh"), "ts")
            .withColumn("label", (F.col("price_eur_mwh") <= 0).cast("double"))
            .withColumn("year", F.year("ts")))


# ---------------------------------------------------------------------------
# Grid forecasts (ENTSO-E): input of the D+1 model
# ---------------------------------------------------------------------------
def _all_present(cols: list[str]):
    """True if none of `cols` is null."""
    cond = F.col(cols[0]).isNotNull()
    for c in cols[1:]:
        cond = cond & F.col(c).isNotNull()
    return cond


def grid_forecast_table(entsoe_forecast: DataFrame) -> DataFrame:
    """ENTSO-E forecasts (long: area x hour) -> one row per UTC hour with one column per area and field.

    Kept as a separate table (not joined into `training/`), so the weather-only model's input
    does not change. Known gaps in the source (DE-LU load on the local days 22 Feb and
    24 Mar 2022, the first hour of the 25-hour DST-end day in 2023 and 2024; DE-LU wind/solar
    on the DST-end hour 2023-2025) stay **null**, nothing is filled. Two flags say which
    model an hour can be used for; `grid_features()` drops the incomplete hours:

    * `load_complete`: AT and DE-LU load forecast present (D+1 model)
    * `renewables_complete`: all five wind/solar forecasts present (explanatory model only:
      the DE-LU wind/solar forecast is published after the day-ahead auction)
    """
    return (pivot_grid(entsoe_forecast)
            .withColumn("load_complete", _all_present(GRID_LOAD_COLUMNS))
            .withColumn("renewables_complete", _all_present(GRID_RENEWABLE_COLUMNS))
            .withColumn("year", F.year("ts"))
            .select("ts", *GRID_COLUMNS, "load_complete", "renewables_complete", "year"))


# ---------------------------------------------------------------------------
# Writing
# ---------------------------------------------------------------------------
def write_table(df: DataFrame, name: str, out_dir: Path = CURATED_DIR) -> int:
    """Overwrite `out_dir/name/` as Parquet partitioned by year (one file per year) and return the row count.

    Spark's `_SUCCESS` marker and `.crc` checksum files are removed afterwards: readers
    do not need them (the whole of `data/curated/` is git-ignored anyway).
    """
    path = out_dir / name
    df.repartition("year").write.mode("overwrite").partitionBy("year").parquet(str(path))
    for junk in [*path.rglob("*.crc"), *path.rglob("_SUCCESS")]:
        junk.unlink()
    return df.sparkSession.read.parquet(str(path)).count()


def write_quality_report(report: pd.DataFrame, out_dir: Path = CURATED_DIR) -> Path:
    """The (tiny) summary table as one Parquet file, written with pandas/pyarrow."""
    path = out_dir / "quality_report.parquet"
    report.to_parquet(path, index=False)
    return path


def prepare(spark: SparkSession) -> None:
    """Session settings for the Parquet output.

    TIMESTAMP_MICROS (instead of Spark's legacy INT96) stores `ts` as a proper UTC
    timestamp, so pandas reads it back as `datetime64[us, UTC]`.
    """
    spark.conf.set("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")


def main() -> None:
    start = time.time()
    spark = get_spark_with_mongo("curate")
    prepare(spark)
    CURATED_DIR.mkdir(parents=True, exist_ok=True)

    # Read every collection once; all checks and tables reuse the cached DataFrames
    raw_prices = read_prices(spark).cache()
    archive = read_weather(spark, WEATHER_ARCHIVE).cache()
    hist = read_weather(spark, WEATHER_HISTORICAL_FORECAST).cache()
    entsoe = read_entsoe_forecast(spark).cache()
    print(f"MongoDB: prices {raw_prices.count():,}, weather_archive {archive.count():,}, "
          f"weather_historical_forecast {hist.count():,}, entsoe_forecast {entsoe.count():,} documents")

    grid = grid_forecast_table(entsoe).cache()
    checks = quality.run_all(raw_prices, archive, hist)
    checks.update(quality.run_grid(entsoe, grid, GRID_COLUMNS))
    report = quality.summary(checks)
    print(f"\nQuality report ({int(report['ok'].sum())}/{len(report)} checks ok):")
    print(report.to_string(index=False))
    write_quality_report(report)

    prices = clean_prices(raw_prices).cache()
    counts = {"prices": write_table(prices, "prices"),
              "weather_archive_hourly": write_table(weather_archive_hourly(archive, prices), "weather_archive_hourly"),
              "training": write_table(training_table(hist, prices), "training"),
              "grid_forecast": write_table(grid, "grid_forecast")}
    print(f"\nCurated tables in {CURATED_DIR}:")
    for name, n in counts.items():
        print(f"  {name:<24} {n:>8,} rows")
    print(f"done in {time.time() - start:.0f} s")
    spark.stop()


if __name__ == "__main__":
    main()
