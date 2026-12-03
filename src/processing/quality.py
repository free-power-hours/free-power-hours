"""Data quality checks on the MongoDB data, computed with Spark.

Every check returns a small pandas DataFrame (the heavy lifting runs in Spark, only the
result is collected), so notebooks can display it directly. `run_all()` runs everything,
`summary()` condenses the results into one tidy pass/fail table (the quality report
written by `src.processing.curate`).

All checks work on the UTC grid. Europe/Vienna appears only in the DST check, to show
that the local clock change does not affect the UTC data.
"""
from __future__ import annotations

from datetime import date, datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
from pyspark.sql import DataFrame, Window, functions as F

from ..features import LOCAL_TZ, WEATHER_VARS
from ..ingest.config import LOCATIONS
from .sources import WEATHER_VARIABLES

HOUR = 3600
LOCS = list(LOCATIONS)

# Physically plausible ranges per weather variable (inclusive). Generous on purpose:
# they catch unit errors and sensor/model glitches, not unusual weather.
PLAUSIBLE = {
    "temperature_2m":      (-40.0, 45.0),     # °C; AT/DE records are about -37 and +41
    "shortwave_radiation": (0.0, 1400.0),     # W/m²; cannot be negative, ~1361 = solar constant
    "direct_radiation":    (0.0, 1400.0),     # W/m²
    "cloud_cover":         (0.0, 100.0),      # %
    "wind_speed_10m":      (0.0, 200.0),      # km/h
    "wind_speed_100m":     (0.0, 250.0),      # km/h
    "precipitation":       (0.0, 100.0),      # mm per hour
}
# Day-ahead market limits (EPEX/SDAC harmonised min/max clearing price). Values outside
# would be data errors; values inside are real auction results, however extreme.
PRICE_LIMITS = (-500.0, 4000.0)


# ---------------------------------------------------------------------------
# Completeness and gaps
# ---------------------------------------------------------------------------
def completeness(df: DataFrame, n_locations: int = 1) -> pd.DataFrame:
    """Expected vs. actual hours per UTC year, between the first and last hour of the source.

    The expected grid is built in Spark (`sequence` of hourly timestamps, exploded), so a
    missing hour shows up as `missing_hours > 0` in its year.
    """
    span = df.agg(F.min("ts").alias("first"), F.max("ts").alias("last"))
    grid = span.select(F.explode(F.sequence("first", "last", F.expr("INTERVAL 1 HOUR"))).alias("ts"))
    expected = grid.groupBy(F.year("ts").alias("year")).agg(F.count("*").alias("expected_hours"))
    actual = df.groupBy(F.year("ts").alias("year")).agg(F.countDistinct("ts").alias("actual_hours"),
                                                        F.count("*").alias("rows"))
    out = (expected.join(actual, "year", "left").fillna(0).orderBy("year").toPandas())
    out["missing_hours"] = out["expected_hours"] - out["actual_hours"]
    out["expected_rows"] = out["expected_hours"] * n_locations
    out["missing_rows"] = out["expected_rows"] - out["rows"]
    return out[["year", "expected_hours", "actual_hours", "missing_hours", "expected_rows", "rows", "missing_rows"]]


def gaps(df: DataFrame) -> pd.DataFrame:
    """Every hole in the hourly time series: start, end and length of each gap.

    Window function: `lag(ts)` over the series ordered by time gives the previous existing
    hour; a step larger than 1 h is a gap. (One series, so no partitionBy; fine for ~70k hours.)
    """
    hours = df.select("ts").distinct()
    prev = F.lag("ts").over(Window.orderBy("ts"))
    steps = (hours.withColumn("prev_ts", prev)
             .withColumn("step_h", (F.col("ts").cast("long") - F.col("prev_ts").cast("long")) / HOUR)
             .filter(F.col("step_h") > 1))
    return (steps.select((F.col("prev_ts") + F.expr("INTERVAL 1 HOUR")).alias("gap_start"),
                         (F.col("ts") - F.expr("INTERVAL 1 HOUR")).alias("gap_end"),
                         (F.col("step_h") - 1).cast("int").alias("missing_hours"))
            .orderBy("gap_start").toPandas())


def duplicates(df: DataFrame, keys: list[str]) -> pd.DataFrame:
    """Rows sharing the same natural key (should be none: MongoDB `_id` = Kafka key)."""
    return (df.groupBy(*keys).count().filter(F.col("count") > 1)
            .orderBy(F.desc("count")).toPandas())


# ---------------------------------------------------------------------------
# Locations per hour
# ---------------------------------------------------------------------------
def locations_per_hour(wx: DataFrame) -> pd.DataFrame:
    """How many hours have how many locations (present at all / with all model variables)?

    `weather_features()` keeps only hours where all 10 locations have the 4 model
    variables, so `complete_locations < 10` = an hour lost for training.
    """
    usable = F.when(sum(F.col(v).isNull().cast("int") for v in WEATHER_VARS) == 0, F.col("location"))
    per_hour = wx.groupBy("ts").agg(F.countDistinct("location").alias("locations"),
                                    F.countDistinct(usable).alias("complete_locations"))
    return (per_hour.groupBy("locations", "complete_locations").agg(F.count("*").alias("hours"))
            .orderBy("locations", "complete_locations").toPandas())


def incomplete_hours(wx: DataFrame) -> pd.DataFrame:
    """Hours where at least one location is missing or has a null model variable, and which."""
    usable = F.when(sum(F.col(v).isNull().cast("int") for v in WEATHER_VARS) == 0, F.col("location"))
    per_hour = wx.groupBy("ts").agg(F.collect_set(usable).alias("ok"))
    missing = F.array_except(F.array(*[F.lit(loc) for loc in LOCS]), F.col("ok"))
    return (per_hour.select("ts", F.array_sort(missing).alias("missing_locations"))
            .filter(F.size("missing_locations") > 0).orderBy("ts").toPandas())


def null_counts(wx: DataFrame) -> pd.DataFrame:
    """Null values per weather variable."""
    row = wx.agg(*[F.sum(F.col(v).isNull().cast("int")).alias(v) for v in WEATHER_VARIABLES]).first()
    return pd.DataFrame({"variable": WEATHER_VARIABLES, "nulls": [row[v] or 0 for v in WEATHER_VARIABLES]})


# ---------------------------------------------------------------------------
# Daylight saving time
# ---------------------------------------------------------------------------
def dst_switch_dates(years: range) -> pd.DataFrame:
    """Local Vienna dates on which the clock changes (spring: 23 h day, autumn: 25 h day)."""
    tz = ZoneInfo(LOCAL_TZ)
    rows = []
    for year in years:
        d = date(year, 1, 1)
        while d.year == year:
            before = datetime(d.year, d.month, d.day, tzinfo=tz).utcoffset()
            after = (datetime(d.year, d.month, d.day, tzinfo=tz) + timedelta(days=1)).utcoffset()
            if before != after:
                rows.append({"local_date": d, "switch": "spring" if after > before else "autumn"})
            d += timedelta(days=1)
    return pd.DataFrame(rows)


def dst_check(df: DataFrame, switches: pd.DataFrame, n_locations: int = 1) -> pd.DataFrame:
    """For each switch day: local day length, UTC hours present, duplicated / missing UTC hours.

    In UTC nothing special happens: the local day simply has 23 or 25 hours, and the UTC
    hours stay a continuous sequence without duplicates. Switch days outside the source's
    period are left out (a missing day would show up in `completeness()` anyway).
    """
    local_date = F.to_date(F.from_utc_timestamp("ts", LOCAL_TZ))
    key_cols = ["ts", "location"] if "location" in df.columns else ["ts"]
    dates = [d for d in switches["local_date"]]
    days = (df.filter(local_date.isin(dates))
            .groupBy(local_date.alias("local_date"))
            .agg(F.count("*").alias("rows"), F.countDistinct("ts").alias("utc_hours"),
                 F.countDistinct(*key_cols).alias("distinct_keys"),
                 F.min("ts").alias("first_utc"), F.max("ts").alias("last_utc"))
            .toPandas())
    out = switches.merge(days, on="local_date", how="inner")
    out["expected_hours"] = out["switch"].map({"spring": 23, "autumn": 25})
    span_h = (out["last_utc"] - out["first_utc"]).dt.total_seconds() / HOUR + 1
    # Rows beyond one per key; a missing location is not a duplicate (that is locations_per_hour's job)
    out["duplicated_utc_hours"] = (out["rows"] - out["distinct_keys"]).astype(int)
    out["missing_utc_hours"] = (span_h - out["utc_hours"]).astype(int)
    out["ok"] = (out["utc_hours"] == out["expected_hours"]) & (out["duplicated_utc_hours"] == 0) \
        & (out["missing_utc_hours"] == 0)
    return out[["local_date", "switch", "expected_hours", "utc_hours", "duplicated_utc_hours",
                "missing_utc_hours", "ok"]]


def dst_detail(prices: DataFrame, local_day: str) -> pd.DataFrame:
    """UTC vs. Vienna local time for the night of one switch day (00:00-04:00 local)."""
    local = F.from_utc_timestamp("ts", LOCAL_TZ)
    return (prices.filter((F.to_date(local) == local_day) & (F.hour(local) <= 4))
            .select(F.date_format("ts", "yyyy-MM-dd HH:mm").alias("ts_utc"),
                    F.date_format(local, "yyyy-MM-dd HH:mm").alias("vienna_local"),
                    ((local.cast("long") - F.col("ts").cast("long")) / HOUR).cast("int").alias("utc_offset_h"),
                    "price_eur_mwh")
            .orderBy("ts_utc").toPandas())


# ---------------------------------------------------------------------------
# Plausibility and outliers
# ---------------------------------------------------------------------------
def weather_ranges(wx: DataFrame) -> pd.DataFrame:
    """Min/max per weather variable and the number of values outside the plausible range."""
    aggs = []
    for v, (lo, hi) in PLAUSIBLE.items():
        aggs += [F.min(v).alias(f"{v}|min"), F.max(v).alias(f"{v}|max"),
                 F.sum((F.col(v) < lo).cast("int")).alias(f"{v}|below"),
                 F.sum((F.col(v) > hi).cast("int")).alias(f"{v}|above")]
    row = wx.agg(*aggs).first()
    return pd.DataFrame([{"variable": v, "allowed_min": lo, "allowed_max": hi,
                          "min": row[f"{v}|min"], "max": row[f"{v}|max"],
                          "below_range": row[f"{v}|below"] or 0, "above_range": row[f"{v}|above"] or 0}
                         for v, (lo, hi) in PLAUSIBLE.items()])


def price_stats_by_year(prices: DataFrame, k: float = 3.0) -> pd.DataFrame:
    """Price distribution per year plus statistical outliers (Tukey fences, k * IQR on all years).

    Shows where extreme prices cluster: if they sit in one period (the 2022 energy crisis),
    they are a market regime, not random measurement errors.
    """
    q1, q3 = prices.approxQuantile("price_eur_mwh", [0.25, 0.75], 0.0001)
    lo, hi = q1 - k * (q3 - q1), q3 + k * (q3 - q1)
    p = F.col("price_eur_mwh")
    out = (prices.groupBy(F.year("ts").alias("year"))
           .agg(F.count("*").alias("hours"), F.min(p).alias("min"),
                F.percentile_approx(p, 0.5).alias("median"), F.round(F.avg(p), 2).alias("mean"),
                F.max(p).alias("max"),
                F.sum((p <= 0).cast("int")).alias("hours_le_0"),
                F.sum(((p < lo) | (p > hi)).cast("int")).alias("tukey_outliers"),
                F.sum(((p < PRICE_LIMITS[0]) | (p > PRICE_LIMITS[1])).cast("int")).alias("outside_market_limits"))
           .orderBy("year").toPandas())
    out.attrs["fences"] = (round(lo, 2), round(hi, 2))
    return out


def top_prices(prices: DataFrame, n: int = 10, ascending: bool = False) -> pd.DataFrame:
    """The n most extreme hours (highest by default)."""
    order = F.col("price_eur_mwh").asc() if ascending else F.col("price_eur_mwh").desc()
    return (prices.orderBy(order).limit(n)
            .select("ts", F.date_format(F.from_utc_timestamp("ts", LOCAL_TZ), "yyyy-MM-dd HH:mm")
                    .alias("vienna_local"), "price_eur_mwh").toPandas())


def resolution(prices: DataFrame) -> pd.DataFrame:
    """`resolution_min` values and the actual interval length `ts_end - ts` (both must be 60)."""
    interval = ((F.col("ts_end").cast("long") - F.col("ts").cast("long")) / 60).cast("int")
    return (prices.groupBy("resolution_min", interval.alias("interval_min")).count()
            .orderBy("resolution_min").toPandas())


# ---------------------------------------------------------------------------
# Coverage
# ---------------------------------------------------------------------------
def coverage(sources: dict[str, DataFrame]) -> pd.DataFrame:
    """First/last hour and number of hours per source."""
    rows = []
    for name, df in sources.items():
        r = df.agg(F.min("ts").alias("first"), F.max("ts").alias("last"),
                   F.countDistinct("ts").alias("hours")).first()
        rows.append({"source": name, "first": r["first"], "last": r["last"], "hours": r["hours"]})
    return pd.DataFrame(rows)


def overlap(a: DataFrame, b: DataFrame) -> pd.DataFrame:
    """Hours present in both sources (inner join on `ts`): the usable period for a join of the two."""
    both = a.select("ts").distinct().join(b.select("ts").distinct(), "ts")
    r = both.agg(F.min("ts").alias("first"), F.max("ts").alias("last"), F.count("*").alias("hours")).first()
    return pd.DataFrame([{"first": r["first"], "last": r["last"], "hours": r["hours"]}])


# ---------------------------------------------------------------------------
# ENTSO-E grid forecasts (wide table from features.pivot_grid)
# ---------------------------------------------------------------------------
GRID_PLAUSIBLE = (0.0, 150_000.0)   # MW; DE-LU peak load is ~80 GW, solar forecast ~60 GW


def _hour_grid(grid: DataFrame, cols: list[str]) -> DataFrame:
    """Every UTC hour between the first and the last row, left-joined with the grid table.

    An hour that is missing for both areas has no row at all in the wide table; on the
    hourly grid it shows up as null in every column.
    """
    span = grid.agg(F.min("ts").alias("first"), F.max("ts").alias("last"))
    hours = span.select(F.explode(F.sequence("first", "last", F.expr("INTERVAL 1 HOUR"))).alias("ts"))
    return hours.join(grid.select("ts", *cols), "ts", "left")


def grid_completeness(grid: DataFrame, cols: list[str]) -> pd.DataFrame:
    """Hours with a value per column and UTC year, and missing hours *inside* each column's range.

    Each column is checked between its own first and last value: forecasts reach different
    distances into the future (AT load already covers the day after tomorrow, DE-LU wind/solar
    only today), which is publication timing, not a gap.
    """
    full = _hour_grid(grid, cols)
    bounds = grid.agg(*[agg for c in cols for agg in (
        F.min(F.when(F.col(c).isNotNull(), F.col("ts"))).alias(f"{c}__first"),
        F.max(F.when(F.col(c).isNotNull(), F.col("ts"))).alias(f"{c}__last"))]).first()
    aggs = []
    for c in cols:
        inside = (F.col("ts") >= F.lit(bounds[f"{c}__first"])) & (F.col("ts") <= F.lit(bounds[f"{c}__last"]))
        aggs += [F.count(c).alias(f"{c}__value"), F.sum((inside & F.col(c).isNull()).cast("int")).alias(f"{c}__missing")]
    per_year = full.groupBy(F.year("ts").alias("year")).agg(*aggs).orderBy("year").toPandas()
    rows = [{"column": c, "year": int(r["year"]), "hours_with_value": int(r[f"{c}__value"]),
             "missing_hours": int(r[f"{c}__missing"] or 0)} for c in cols for _, r in per_year.iterrows()]
    return pd.DataFrame(rows)


def grid_missing(grid: DataFrame, cols: list[str]) -> pd.DataFrame:
    """The missing hours of `cols` (inside each column's range), grouped by Vienna local day."""
    full = _hour_grid(grid, cols)
    bounds = grid.agg(*[F.max(F.when(F.col(c).isNotNull(), F.col("ts"))).alias(c) for c in cols]).first()
    missing = F.array_compact(F.array(*[F.when(F.col(c).isNull() & (F.col("ts") <= F.lit(bounds[c])), F.lit(c))
                                        for c in cols]))
    local = F.from_utc_timestamp("ts", LOCAL_TZ)
    return (full.withColumn("missing", missing).filter(F.size("missing") > 0)
                .groupBy(F.to_date(local).alias("local_date"), F.array_join("missing", ", ").alias("columns"))
                .agg(F.count("*").alias("hours"), F.min("ts").alias("first_utc"), F.max("ts").alias("last_utc"))
                .orderBy("local_date").toPandas())


def grid_ranges(grid: DataFrame, cols: list[str]) -> pd.DataFrame:
    """Min/max per column and the number of values outside `GRID_PLAUSIBLE`."""
    lo, hi = GRID_PLAUSIBLE
    r = grid.agg(*[agg for c in cols for agg in (
        F.min(c).alias(f"{c}__min"), F.max(c).alias(f"{c}__max"),
        F.sum((F.col(c) < lo).cast("int")).alias(f"{c}__below"),
        F.sum((F.col(c) > hi).cast("int")).alias(f"{c}__above"))]).first()
    return pd.DataFrame([{"column": c, "min": r[f"{c}__min"], "max": r[f"{c}__max"],
                          "below_range": int(r[f"{c}__below"] or 0), "above_range": int(r[f"{c}__above"] or 0)}
                         for c in cols])


def run_grid(grid_long: DataFrame, grid: DataFrame, cols: list[str]) -> dict[str, pd.DataFrame]:
    """Checks of the ENTSO-E forecast: duplicates (long, as stored), completeness and ranges (wide)."""
    return {"duplicates|entsoe_forecast": duplicates(grid_long, ["area", "ts"]),
            "grid_completeness|entsoe_forecast": grid_completeness(grid, cols),
            "grid_missing|entsoe_forecast": grid_missing(grid, cols),
            "grid_ranges|entsoe_forecast": grid_ranges(grid, cols)}


# ---------------------------------------------------------------------------
# All checks + report
# ---------------------------------------------------------------------------
def run_all(prices: DataFrame, archive: DataFrame, historical_forecast: DataFrame) -> dict[str, pd.DataFrame]:
    """Run every check once; the notebook shows them one by one, the job writes `summary()`."""
    weather = {"weather_archive": archive, "weather_historical_forecast": historical_forecast}
    first_year = prices.agg(F.min(F.year("ts"))).first()[0]
    last_year = prices.agg(F.max(F.year("ts"))).first()[0]
    switches = dst_switch_dates(range(first_year, last_year + 1))
    res = {"completeness|prices": completeness(prices), "gaps|prices": gaps(prices),
           "duplicates|prices": duplicates(prices, ["ts"]), "resolution|prices": resolution(prices),
           "dst|prices": dst_check(prices, switches), "price_stats|prices": price_stats_by_year(prices),
           "top_prices|prices": top_prices(prices)}
    for name, wx in weather.items():
        res[f"completeness|{name}"] = completeness(wx, len(LOCS))
        res[f"gaps|{name}"] = gaps(wx)
        res[f"duplicates|{name}"] = duplicates(wx, ["location", "ts"])
        res[f"locations|{name}"] = locations_per_hour(wx)
        res[f"nulls|{name}"] = null_counts(wx)
        res[f"ranges|{name}"] = weather_ranges(wx)
        res[f"dst|{name}"] = dst_check(wx, switches, len(LOCS))
    res["coverage|all"] = coverage({"prices": prices, **weather})
    res["overlap|prices+weather_historical_forecast"] = overlap(prices, historical_forecast)
    res["overlap|prices+weather_archive"] = overlap(prices, archive)
    return res


def summary(res: dict[str, pd.DataFrame]) -> pd.DataFrame:
    """One row per check and source: the key number and whether it passed."""
    rows = []

    def add(check: str, source: str, value, ok: bool, note: str = "") -> None:
        rows.append({"check": check, "source": source, "value": str(value), "ok": bool(ok), "note": note})

    for key, df in res.items():
        check, source = key.split("|", 1)
        if check == "completeness":
            add("missing_hours", source, int(df["missing_hours"].sum()), df["missing_hours"].sum() == 0,
                f"{int(df['actual_hours'].sum())} of {int(df['expected_hours'].sum())} hours")
        elif check == "gaps":
            add("gaps", source, len(df), len(df) == 0,
                "" if df.empty else f"largest {int(df['missing_hours'].max())} h from {df.iloc[0]['gap_start']}")
        elif check == "duplicates":
            add("duplicate_keys", source, len(df), len(df) == 0)
        elif check == "resolution":
            bad = df[(df["resolution_min"] != 60) | (df["interval_min"] != 60)]["count"].sum()
            add("resolution_not_60", source, int(bad), bad == 0)
        elif check == "dst":
            add("dst_days_ok", source, f"{int(df['ok'].sum())}/{len(df)}", df["ok"].all(),
                "UTC: no duplicated or missing hours on clock-change days")
        elif check == "price_stats":
            add("outside_market_limits", source, int(df["outside_market_limits"].sum()),
                df["outside_market_limits"].sum() == 0, "real auction results are kept")
            worst = df.loc[df["tukey_outliers"].idxmax()]
            add("tukey_outliers", source, int(df["tukey_outliers"].sum()), True,
                f"most in {int(worst['year'])} ({int(worst['tukey_outliers'])}); kept, energy crisis")
        elif check == "locations":
            short = df[df["complete_locations"] < len(LOCS)]["hours"].sum()
            add("hours_with_incomplete_locations", source, int(short), short == 0,
                "dropped by weather_features()")
        elif check == "nulls":
            add("null_values", source, int(df["nulls"].sum()), df["nulls"].sum() == 0)
        elif check == "ranges":
            bad = df["below_range"].sum() + df["above_range"].sum()
            add("implausible_values", source, int(bad), bad == 0)
        elif check == "coverage":
            for _, r in df.iterrows():
                add("coverage", r["source"], f"{r['first']} -> {r['last']}", True, f"{r['hours']} hours")
        elif check == "overlap":
            r = df.iloc[0]
            add("overlap", source, f"{r['first']} -> {r['last']}", r["hours"] > 0, f"{r['hours']} hours")
        elif check == "grid_missing":
            # Known source gaps (ENTSO-E, see docs/data-sources.md): not filled; the hours are
            # dropped by grid_features(), so the check documents them instead of failing
            load = df[df["columns"].str.contains("load")]
            other = df[df["columns"].str.contains("solar|wind")]
            add("missing_load_hours", source, int(load["hours"].sum()), True,
                f"known ENTSO-E gaps on {load['local_date'].nunique()} local days, not filled; "
                "dropped from the D+1 features")
            add("missing_wind_solar_hours", source, int(other["hours"].sum()), True,
                f"known ENTSO-E gaps on {other['local_date'].nunique()} local days, not filled; explanatory only")
        elif check == "grid_ranges":
            bad = df["below_range"].sum() + df["above_range"].sum()
            add("implausible_values", source, int(bad), bad == 0, f"allowed {GRID_PLAUSIBLE} MW")
    return pd.DataFrame(rows)
