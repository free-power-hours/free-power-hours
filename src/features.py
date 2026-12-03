"""Feature engineering shared by training (notebooks/05_training.ipynb) and live scoring (src/predict.py).

Both must build features with exactly this code: a saved model expects the
same columns, in the same meaning, as it was trained on.

Two groups of features:

* `weather_features()`: weather forecast + calendar, available for the whole 7-day horizon
  -> the weather-only model (`WEATHER_ONLY`).
* `grid_features()`: the TSOs' day-ahead **load forecast** (ENTSO-E, AT and DE-LU). It is
  published before the day-ahead auction closes (12:00 CET), but only for today and
  tomorrow -> the D+1 model (`D1 = WEATHER_ONLY + D1_EXTRA`), used only for hours whose
  load forecast exists. `grid_renewable_features()` adds the TSOs' wind/solar forecast,
  which for DE-LU is published only *after* the auction: explanatory analysis only
  (`D1_RENEWABLE`), never for live scoring.

No lagged prices. Live scoring predicts up to 7 days ahead, and for those hours the
prices of the previous hours/days are not known yet (the day-ahead auction publishes
them one day at a time). A model trained on "price 1 h / 24 h ago" would get a value in
training that it can never get live, so it would look better in the notebook than it
really is.

The model inputs are the explicit lists at the end of this module (`WEATHER_ONLY`, `D1`,
`D1_RENEWABLE`), so adding a column to a table never silently changes a model.
"""
from __future__ import annotations

from datetime import date
from functools import lru_cache

import holidays
from pyspark.sql import DataFrame, Window, functions as F, types as T

from .ingest.config import LOCATIONS

LOCS = list(LOCATIONS)

# Weather messages (openmeteo.* topics), only the fields the model uses.
# `issued_at` exists only in openmeteo.forecast and stays null elsewhere.
WEATHER_SCHEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("ts", T.TimestampType()), ("location", T.StringType()),
    ("temperature_2m", T.DoubleType()), ("shortwave_radiation", T.DoubleType()),
    ("cloud_cover", T.DoubleType()), ("wind_speed_100m", T.DoubleType()),
    ("ingested_at", T.TimestampType()), ("issued_at", T.TimestampType())]])

PRICE_SCHEMA = T.StructType([T.StructField("ts", T.TimestampType()),
                             T.StructField("price_eur_mwh", T.DoubleType()),
                             T.StructField("ingested_at", T.TimestampType())])

WEATHER_VARS = ["temperature_2m", "shortwave_radiation", "cloud_cover", "wind_speed_100m"]
DE_SOLAR = ["munich_rad", "stuttgart_rad", "berlin_rad"]
DE_WIND = ["husum_wind", "hamburg_wind", "berlin_wind"]
AT_SOLAR = [f"{loc}_rad" for loc, (country, *_) in LOCATIONS.items() if country == "AT"]
# Categorical calendar columns: one-hot encoded in training, not used as plain numbers
CALENDAR = ["hour", "weekday", "month"]

LOCAL_TZ = "Europe/Vienna"
HOUR = 3600   # seconds; the time windows below are defined on epoch seconds


def parse_kafka(raw: DataFrame, schema: T.StructType) -> DataFrame:
    """Kafka rows (binary key/value) -> one column per JSON field."""
    return raw.select(F.from_json(F.col("value").cast("string"), schema).alias("v")).select("v.*")


def align_to_price_hour(latest: DataFrame) -> DataFrame:
    """Shift solar radiation so every weather row describes the *price hour* starting at `ts`.

    Time conventions differ between the sources:

    * aWATTar / ENTSO-E: `ts` = **start** of the delivery hour (ts 12:00 = 12:00-13:00).
    * Open-Meteo `shortwave_radiation`: mean over the **preceding** hour (ts 13:00 = 12:00-13:00).
    * Open-Meteo temperature, cloud cover, wind: instantaneous values **at** `ts`.

    A plain join on `ts` would pair the price of 12:00-13:00 with the radiation of 11:00-12:00,
    one hour too early. So the radiation of a price hour is the Open-Meteo value 1 h *later*
    (window over time per location, exactly +1 h; null if that hour is missing). The
    instantaneous variables stay at `ts` (the value at the start of the hour).

    Consequence: the last hour of a series (e.g. the end of a 7-day forecast, always a night
    hour) has no radiation value and is dropped by the completeness rule.
    """
    next_hour = (Window.partitionBy("location").orderBy(F.col("ts").cast("long"))
                 .rangeBetween(HOUR, HOUR))
    return latest.withColumn("shortwave_radiation", F.first("shortwave_radiation").over(next_hour))


@lru_cache
def holiday_dates(country: str) -> list[date]:
    """Public holidays of one country (national level, `holidays` package) from 2015 to next year.

    The list is small (~10-13 dates per year), so it goes into the Spark plan as a
    literal set (`isin`) that every executor checks locally: no join, no Python UDF.
    "Next year" covers live forecasts, which reach at most 7 days ahead.
    """
    years = range(2015, date.today().year + 2)
    return sorted(holidays.country_holidays(country, years=years))


def weather_features(wx: DataFrame) -> DataFrame:
    """Long weather table (one row per location and hour) -> one feature row per hour.

    * Per location: solar radiation, wind at 100 m, temperature, cloud cover (munich_rad, husum_wind, ...)
    * Totals: de_solar_sum, de_wind_mean, at_solar_sum (prices react to total output, not one city)
    * Time windows (Spark window functions, see below): rolling means, daily totals, wind ramp
    * Calendar (Europe/Vienna local time): hour, weekday, month, weekend, holiday_at, holiday_de

    Missing data: an hour is kept only if all locations delivered all variables.
    Filling gaps with 0 would mean "0 °C, no sun, no wind" (= a typical
    expensive hour), so a single missing city would distort the prediction.
    Training and live scoring use this same rule.
    """
    # Upsert semantics from the data contract: keep the latest message per key
    latest = wx.groupBy("location", "ts").agg(*[F.max_by(c, "ingested_at").alias(c) for c in WEATHER_VARS])
    # Radiation is a mean over the preceding hour -> align it to the price hour starting at ts
    latest = align_to_price_hour(latest)
    # Keep only complete hours: count the usable locations per hour (window function)
    # and require all of them. Checked on the long table, before the pivot, so the
    # wide table never contains nulls. (A null filter on the 40 wide columns after
    # the pivot makes Spark's optimizer run out of memory once window functions
    # and a later filter, e.g. the train/test split, are added.)
    usable = latest.filter(F.col("location").isin(LOCS)).dropna(subset=WEATHER_VARS)
    complete = (usable.withColumn("n_locations", F.count("*").over(Window.partitionBy("ts")))
                      .filter(F.col("n_locations") == len(LOCS)))
    wide = complete.groupBy("ts").pivot("location", LOCS).agg(
        F.first("shortwave_radiation").alias("rad"), F.first("wind_speed_100m").alias("wind"),
        F.first("temperature_2m").alias("temp"), F.first("cloud_cover").alias("cloud"))

    hourly = (wide.withColumn("de_solar_sum", sum(F.col(c) for c in DE_SOLAR))
                  .withColumn("de_wind_mean", sum(F.col(c) for c in DE_WIND) / len(DE_WIND))
                  .withColumn("at_solar_sum", sum(F.col(c) for c in AT_SOLAR)))
    return _window_features(hourly).transform(_calendar_features)


def _window_features(hourly: DataFrame) -> DataFrame:
    """Rolling, daily and "change since last hour" features with Spark window functions.

    The rolling windows and the lag are defined on *time* (rangeBetween on epoch
    seconds), not on row positions (rowsBetween / lag). After dropping incomplete
    hours there can be gaps; with row positions, "the previous row" would then
    silently be 2 or 3 hours earlier. With a time range, a missing hour is simply
    not in the window.

    Edges: at the start of the data (first hours of a forecast poll, first hour
    of training) a 6 h window only contains the hours that exist, so the mean is
    over fewer hours but never null. The wind ramp has no previous hour there
    and is set to 0 ("no known change"). A live poll starts at 00:00 UTC of
    today, so these edge hours (about 00:00-05:00 UTC) lie in the past for polls
    after ~05:00 UTC. Only polls between 00:00 and 05:00 UTC score upcoming
    night hours with these shortened windows; the effect on p_negative was
    measured as negligible (~1e-4), because there is no sun at night.

    Daily features use the UTC calendar day, not the local one: a live poll
    always covers whole UTC days (00:00-23:00 UTC, 7 days), so every daily
    window is complete and identical to training. A local day would be cut
    at both ends of a poll, and the last 1-2 hours of the horizon would form a
    "day" with only night hours (daily solar sum 0). The two day definitions
    differ only by the 1-2 night hours around midnight, when there is no sun.
    """
    t = F.col("ts").cast("long")
    # No partitionBy: one hourly series. That moves all rows into one partition,
    # which is fine for ~40k hours of training data (and ~170 per live poll).
    def trailing(hours: int):
        return Window.orderBy(t).rangeBetween(-(hours - 1) * HOUR, 0)   # this hour and the (hours-1) before
    prev_hour = Window.orderBy(t).rangeBetween(-HOUR, -HOUR)             # exactly 1 h earlier, null if missing
    day = Window.partitionBy(F.to_date("ts"))                           # whole UTC day (session time zone = UTC)

    return (hourly
            .withColumn("de_solar_avg_3h", F.avg("de_solar_sum").over(trailing(3)))
            .withColumn("de_solar_avg_6h", F.avg("de_solar_sum").over(trailing(6)))
            .withColumn("de_wind_avg_3h", F.avg("de_wind_mean").over(trailing(3)))
            .withColumn("de_wind_avg_6h", F.avg("de_wind_mean").over(trailing(6)))
            .withColumn("de_wind_ramp_1h", F.coalesce(
                F.col("de_wind_mean") - F.first("de_wind_mean").over(prev_hour), F.lit(0.0)))
            .withColumn("de_solar_day_sum", F.sum("de_solar_sum").over(day))
            .withColumn("de_solar_day_max", F.max("de_solar_sum").over(day))
            .withColumn("de_wind_day_mean", F.avg("de_wind_mean").over(day))
            .withColumn("at_solar_day_sum", F.sum("at_solar_sum").over(day)))


def _calendar_features(df: DataFrame) -> DataFrame:
    """Hour, weekday, month, weekend and holiday flags in Europe/Vienna local time.

    Demand (and so the price) follows the local clock: midday solar peak,
    lower load on weekends and public holidays. DE holidays matter as well:
    the Austrian price is tightly coupled to the much larger German market.
    """
    local = F.from_utc_timestamp("ts", LOCAL_TZ)
    local_date = F.to_date(local)
    return (df.withColumn("hour", F.hour(local))
              .withColumn("weekday", F.weekday(local))   # 0 = Monday ... 6 = Sunday
              .withColumn("month", F.month(local))
              .withColumn("weekend", (F.col("weekday") >= 5).cast("double"))
              .withColumn("holiday_at", local_date.isin(holiday_dates("AT")).cast("double"))
              .withColumn("holiday_de", local_date.isin(holiday_dates("DE")).cast("double")))


def numeric_feature_cols(features: DataFrame) -> list[str]:
    """All feature columns except the timestamp and the calendar categories.

    Kept for exploration; models use the explicit lists below (`WEATHER_ONLY`, `D1`, ...).
    """
    return [c for c in features.columns if c not in ["ts", *CALENDAR]]


# ---------------------------------------------------------------------------
# ENTSO-E grid forecasts (collection entsoe_forecast, curated table grid_forecast/)
# ---------------------------------------------------------------------------
# Long rows as stored in MongoDB: one row per area and hour
GRID_SCHEMA = T.StructType([T.StructField(c, t) for c, t in [
    ("ts", T.TimestampType()), ("area", T.StringType()),
    ("load_forecast_mw", T.DoubleType()), ("solar_forecast_mw", T.DoubleType()),
    ("wind_onshore_forecast_mw", T.DoubleType()), ("wind_offshore_forecast_mw", T.DoubleType()),
    ("ingested_at", T.TimestampType())]])
GRID_AREAS = {"AT": "at", "DE_LU": "de"}   # ENTSO-E area -> column prefix
_GRID_FIELDS = {"load_forecast_mw": "load_fc_mw", "solar_forecast_mw": "solar_fc_mw",
                "wind_onshore_forecast_mw": "wind_onshore_fc_mw", "wind_offshore_forecast_mw": "wind_offshore_fc_mw"}
# Wide columns of the curated table (AT has no offshore wind, so there is no at_wind_offshore_fc_mw)
GRID_LOAD_COLUMNS = ["at_load_fc_mw", "de_load_fc_mw"]
GRID_RENEWABLE_COLUMNS = ["at_solar_fc_mw", "at_wind_onshore_fc_mw",
                          "de_solar_fc_mw", "de_wind_onshore_fc_mw", "de_wind_offshore_fc_mw"]
GRID_COLUMNS = GRID_LOAD_COLUMNS + GRID_RENEWABLE_COLUMNS


def pivot_grid(long: DataFrame) -> DataFrame:
    """entsoe_forecast rows (area, ts, *_forecast_mw, ingested_at) -> one row per UTC hour.

    Newest message per (area, ts) first (upsert rule of the data contract), then one
    column per area and field (`at_load_fc_mw`, `de_solar_fc_mw`, ...). A value that
    ENTSO-E has not published (or never published: known gaps) stays null; nothing is filled.
    """
    latest = long.groupBy("area", "ts").agg(*[F.max_by(c, "ingested_at").alias(c) for c in _GRID_FIELDS])
    wide = (latest.filter(F.col("area").isin(list(GRID_AREAS)))
                  .groupBy("ts").pivot("area", list(GRID_AREAS))
                  .agg(*[F.first(c).alias(alias) for c, alias in _GRID_FIELDS.items()]))
    # pivot names the columns <AREA>_<alias>, e.g. DE_LU_load_fc_mw -> de_load_fc_mw
    return wide.select("ts", *[F.col(f"{area}_{alias}").alias(f"{prefix}_{alias}")
                               for area, prefix in GRID_AREAS.items() for alias in _GRID_FIELDS.values()
                               if f"{prefix}_{alias}" in GRID_COLUMNS])


def _local_day():
    """Window over the Vienna local day: the TSOs publish their day-ahead forecasts per local day."""
    return Window.partitionBy(F.to_date(F.from_utc_timestamp("ts", LOCAL_TZ)))


def grid_features(grid: DataFrame) -> DataFrame:
    """Wide grid forecast (pivot_grid / curated grid_forecast) -> load features for the D+1 model.

    Only hours where **both** load forecasts (AT and DE-LU) exist are kept; the model is
    never given a filled-in load. Daily statistics use the Vienna local day (the unit in
    which the TSOs publish the day-ahead forecast), computed over the hours that exist.

    * `at_load_fc_mw`, `de_load_fc_mw`, `load_fc_total_mw`: forecast demand (MW)
    * `load_fc_day_mean_mw`, `_day_max_mw`, `_day_min_mw`: level of the whole day
    * `load_fc_rel_day`: this hour / daily mean (shape of the day: low at night and midday on weekends)
    """
    day = _local_day()
    total = F.col("at_load_fc_mw") + F.col("de_load_fc_mw")
    return (grid.filter(F.col("at_load_fc_mw").isNotNull() & F.col("de_load_fc_mw").isNotNull())
                .withColumn("load_fc_total_mw", total)
                .withColumn("load_fc_day_mean_mw", F.avg("load_fc_total_mw").over(day))
                .withColumn("load_fc_day_max_mw", F.max("load_fc_total_mw").over(day))
                .withColumn("load_fc_day_min_mw", F.min("load_fc_total_mw").over(day))
                .withColumn("load_fc_rel_day", F.col("load_fc_total_mw") / F.col("load_fc_day_mean_mw")))


def grid_renewable_features(grid: DataFrame) -> DataFrame:
    """Output of `grid_features()` + the TSOs' wind/solar forecast. EXPLANATORY ONLY.

    The DE-LU wind/solar forecast is published after the day-ahead auction (deadline 18:00
    the day before), so a model using it could not run before the auction. It answers
    "how much would the TSO renewable forecast add if we had it in time?". Hours where any
    of the five renewable forecasts is missing are dropped.

    * `de_wind_fc_mw` (onshore + offshore), `de_solar_fc_mw`, `at_wind_onshore_fc_mw`, `at_solar_fc_mw`
    * `res_fc_total_mw`: all wind + solar of both areas
    * `residual_load_fc_mw` = `load_fc_total_mw` - `res_fc_total_mw` (what conventional plants must cover)
    * `res_share_of_load`: `res_fc_total_mw` / `load_fc_total_mw`
    * `residual_load_fc_day_min_mw`: lowest residual load of the local day
    """
    res = (F.col("at_solar_fc_mw") + F.col("at_wind_onshore_fc_mw") + F.col("de_solar_fc_mw")
           + F.col("de_wind_onshore_fc_mw") + F.col("de_wind_offshore_fc_mw"))
    return (grid_features(grid).dropna(subset=GRID_RENEWABLE_COLUMNS)
            .withColumn("de_wind_fc_mw", F.col("de_wind_onshore_fc_mw") + F.col("de_wind_offshore_fc_mw"))
            .withColumn("res_fc_total_mw", res)
            .withColumn("residual_load_fc_mw", F.col("load_fc_total_mw") - F.col("res_fc_total_mw"))
            .withColumn("res_share_of_load", F.col("res_fc_total_mw") / F.col("load_fc_total_mw"))
            .withColumn("residual_load_fc_day_min_mw", F.min("residual_load_fc_mw").over(_local_day())))


# ---------------------------------------------------------------------------
# Model inputs: explicit feature lists (numeric; the CALENDAR categories are added one-hot)
# ---------------------------------------------------------------------------
_PER_LOCATION = ["rad", "wind", "temp", "cloud"]   # pivot order in weather_features()
WEATHER_ONLY = ([f"{loc}_{s}" for loc in LOCS for s in _PER_LOCATION]
                + ["de_solar_sum", "de_wind_mean", "at_solar_sum",
                   "de_solar_avg_3h", "de_solar_avg_6h", "de_wind_avg_3h", "de_wind_avg_6h", "de_wind_ramp_1h",
                   "de_solar_day_sum", "de_solar_day_max", "de_wind_day_mean", "at_solar_day_sum",
                   "weekend", "holiday_at", "holiday_de"])
# Load forecast: published before the auction -> allowed for tomorrow (D+1)
D1_EXTRA = ["at_load_fc_mw", "de_load_fc_mw", "load_fc_total_mw",
            "load_fc_day_mean_mw", "load_fc_day_max_mw", "load_fc_day_min_mw", "load_fc_rel_day"]
D1 = WEATHER_ONLY + D1_EXTRA
# TSO wind/solar forecast: published after the auction (DE-LU) -> explanatory only, never live
RENEWABLE_EXTRA = ["at_solar_fc_mw", "at_wind_onshore_fc_mw", "de_solar_fc_mw", "de_wind_fc_mw",
                   "res_fc_total_mw", "residual_load_fc_mw", "res_share_of_load", "residual_load_fc_day_min_mw"]
D1_RENEWABLE = D1 + RENEWABLE_EXTRA
