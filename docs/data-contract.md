# Data Contract: Kafka Topics

This is the interface between the **Data Source Layer** (producers in `src/ingest/`) and the **Storage/Processing Layer** (Spark consumer). Changes to topics, keys or fields must be agreed by both sides and updated here.

## Rules

- **One message per measurement**, value is UTF-8 JSON.
- **All timestamps are ISO-8601 in UTC** (`2024-05-01T00:00:00+00:00`). Local time (Europe/Vienna) is only used for display.
- **The key is the natural id** of a measurement. The same key can arrive more than once (backfill re-runs, price corrections). Consumers must **upsert by key**, never blindly insert.
- **Missing values are JSON `null`**, never `NaN`.
- **Every message has lineage fields:** `source` (which API/endpoint) and `ingested_at` (when it was published).
- Column names in `snake_case`, units in the name where not obvious (`price_eur_mwh`).
- Topics are kept forever (`retention = -1`), so consumers can re-read from offset 0.

## Topics

### `awattar.prices`

| | |
|---|---|
| Key | `ts` (e.g. `2024-05-01T00:00:00+00:00`) |
| Producer | `stream backfill awattar`, `stream live` (only new/changed prices) |

| Field | Type | Unit | Description |
|---|---|---|---|
| `ts` | string (timestamp) | UTC | Start of the delivery interval |
| `ts_end` | string (timestamp) | UTC | End of the delivery interval |
| `price_eur_mwh` | float | EUR/MWh | Day-ahead price, can be negative |
| `resolution_min` | int | minutes | Interval length (currently always 60) |
| `source` | string | | `awattar` |
| `ingested_at` | string (timestamp) | UTC | Publish time |

Example:
```json
{"ts": "2024-05-01T00:00:00+00:00", "ts_end": "2024-05-01T01:00:00+00:00",
 "price_eur_mwh": 49.47, "resolution_min": 60,
 "source": "awattar", "ingested_at": "2026-11-19T13:28:11+00:00"}
```

### `openmeteo.archive`, `openmeteo.historical_forecast`, `openmeteo.forecast`

| | |
|---|---|
| Key | `location\|ts` (e.g. `vienna\|2024-01-01T00:00:00+00:00`) |
| Producer | `stream backfill openmeteo --kind archive / historical_forecast`, `stream live` (forecast) |

| Field | Type | Unit | Description |
|---|---|---|---|
| `ts` | string (timestamp) | UTC | Hour the values apply to |
| `location` | string | | Location key, see [data-sources.md](data-sources.md#locations) |
| `country` | string | | `AT` or `DE` |
| `temperature_2m` | float | °C | |
| `shortwave_radiation` | float | W/m² | Mean over the **preceding** hour (ts 13:00 = 12:00–13:00). Prices use the hour *starting* at `ts`, so the curated tables shift radiation by −1 h (`features.align_to_price_hour`) |
| `direct_radiation` | float | W/m² | |
| `cloud_cover` | int | % | |
| `wind_speed_10m` | float | km/h | |
| `wind_speed_100m` | float | km/h | |
| `precipitation` | float | mm | Sum over the preceding hour |
| `source` | string | | `openmeteo_archive`, `openmeteo_historical_forecast` or `openmeteo_forecast` |
| `ingested_at` | string (timestamp) | UTC | Publish time |
| `issued_at` | string (timestamp) | UTC | **Only in `openmeteo.forecast`:** when this forecast was fetched |

**Forecast topic special case:** every live poll sends a new forecast for the same hours, so the same key appears many times with different values. Depending on the use case, the consumer keeps either the **latest** forecast per key (upsert) or **all** of them (key + `issued_at`, to analyse forecast quality).

Example:
```json
{"ts": "2024-01-01T00:00:00+00:00", "location": "berlin", "country": "DE",
 "temperature_2m": 5.0, "shortwave_radiation": 0.0, "direct_radiation": 0.0,
 "cloud_cover": 100, "wind_speed_10m": 14.1, "wind_speed_100m": 28.5, "precipitation": 0.0,
 "source": "openmeteo_archive", "ingested_at": "2026-11-19T13:28:12+00:00"}
```

### `entsoe.forecast`

| | |
|---|---|
| Key | `area\|ts` (e.g. `DE_LU\|2024-05-01T00:00:00+00:00`) |
| Producer | `stream backfill entsoe`, `stream live` (only new/changed rows) |

TSO day-ahead forecasts from the ENTSO-E Transparency Platform (see [data-sources.md](data-sources.md#3-entso-e--tso-day-ahead-forecasts-and-prices)): the load forecast (A65) and the wind & solar forecast (A69), merged into one row per area and UTC hour. The native 15-minute values are averaged to the hour.

| Field | Type | Unit | Description |
|---|---|---|---|
| `ts` | string (timestamp) | UTC | Hour the forecast applies to |
| `area` | string | | Bidding zone: `AT` or `DE_LU` |
| `load_forecast_mw` | float | MW | Day-ahead total load forecast (mean of the hour) |
| `solar_forecast_mw` | float | MW | Day-ahead solar generation forecast (psrType B16) |
| `wind_onshore_forecast_mw` | float | MW | Day-ahead wind onshore forecast (B19) |
| `wind_offshore_forecast_mw` | float | MW | Day-ahead wind offshore forecast (B18); always `null` for `AT` (no offshore wind) |
| `source` | string | | `entsoe` |
| `ingested_at` | string (timestamp) | UTC | Publish time |

**Availability special case:** the fields of one row are published at different times (load forecast before the day-ahead auction, wind/solar for DE-LU only in the afternoon). The live producer sends a row as soon as one field is known and **re-sends it with all fields** when more become available; a field that is not published yet is `null`. Consumers keep the latest message per key. Which forecast was known at which time is visible in the topic through `ingested_at`.

Example:
```json
{"area": "DE_LU", "ts": "2024-05-12T11:00:00+00:00", "load_forecast_mw": 45210.5,
 "solar_forecast_mw": 38950.25, "wind_onshore_forecast_mw": 6120.0, "wind_offshore_forecast_mw": 1410.75,
 "source": "entsoe", "ingested_at": "2026-11-30T13:40:02+00:00"}
```

### `entsoe.prices`

| | |
|---|---|
| Key | `ts` |
| Producer | `stream backfill entsoe`, `stream live` (only new/changed prices) |

Austrian day-ahead price as published by ENTSO-E (A44, classification sequence 1 = the coupled day-ahead auction). Same fields as `awattar.prices` (`ts`, `ts_end`, `price_eur_mwh`, `resolution_min`, `source` = `entsoe`, `ingested_at`), so both can be compared hour by hour (veracity check). Since 1 Oct 2025 the auction has 15-minute products: `price_eur_mwh` is then the **mean of the four quarter-hour prices** and `resolution_min` = 15 (the native resolution), before that 60.

### `predictions.cheap_hours`

| | |
|---|---|
| Key | `ts` (e.g. `2026-11-21T12:00:00+00:00`) |
| Producer | `python -m src.predict` (Spark Structured Streaming, classifier from `models/cheap_hours`, optional price model from `models/price_regression`; optional D+1 models `models/cheap_hours_d1` / `models/price_regression_d1`; all trained in `notebooks/05_training.ipynb`) |

One message per forecast hour, re-sent for every new forecast poll. Consumers keep the **latest** message per key (or all of them, to see how the prediction changed).

**Which model scores an hour:** the weather-only models cover the whole 7-day forecast. For hours whose TSO day-ahead **load forecast** (AT and DE-LU) is stored in MongoDB `entsoe_forecast` (today and, once published around 10:00 CET, tomorrow), `src.predict` uses the **D+1 model** instead, if that model directory exists. The notebook saves a D+1 model only if it beat the weather-only model on validation: currently only the **price model** (`price_regression_d1`); the D+1 classifier was not better, so `model` is always `cheap_hours`. `model` and `price_model` name the models that produced the message, `threshold` belongs to `model`.

| Field | Type | Unit | Description |
|---|---|---|---|
| `ts` | string (timestamp) | UTC | Hour the prediction applies to |
| `p_negative` | float | 0–1 | Predicted probability that the day-ahead price is ≤ 0 €/MWh (logistic regression without class weights; calibrated on the training period, but in 2026 it over-estimates – see notebooks/05_training.ipynb) |
| `is_negative` | bool | | `p_negative >= threshold` |
| `price_pred_eur_mwh` | float | EUR/MWh | Predicted day-ahead price (linear regression on the weather forecast, plus the TSO load forecast when `price_model` = `price_regression_d1`). **Optional:** only present when `models/price_regression` exists. Good for ranking the hours of a day (cheapest hours), not for the absolute price level |
| `threshold` | float | | Decision threshold of `model` (0.1 = best F1 on the validation period) |
| `model` | string | | Model directory name of the classifier that scored this hour: `cheap_hours` (weather only) or `cheap_hours_d1` (weather + load forecast; only if that model exists) |
| `price_model` | string | | Model directory name of the price model, present together with `price_pred_eur_mwh`: `price_regression` (weather only) or `price_regression_d1` (weather + TSO load forecast, used for hours with a load forecast). Missing in messages from before the D+1 model |
| `forecast_issued_at` | string (timestamp) | UTC | `issued_at` of the forecast poll used (with milliseconds, so it matches `issued_at` in `openmeteo.forecast`) |
| `scored_at` | string (timestamp) | UTC | When the prediction was made |

Example:
```json
{"ts": "2026-12-01T10:00:00+00:00", "p_negative": 0.0598, "is_negative": false, "price_pred_eur_mwh": 104.37,
 "threshold": 0.1, "model": "cheap_hours", "price_model": "price_regression_d1",
 "forecast_issued_at": "2026-11-30T14:34:51.106+00:00", "scored_at": "2026-11-30T14:36:02+00:00"}
```

## Consumer sketch (Spark Structured Streaming)

```python
from pyspark.sql.functions import col, from_json

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")        # localhost:9094 from the host
       .option("subscribe", "awattar.prices")
       .option("startingOffsets", "earliest")
       .load())
prices = raw.select(from_json(col("value").cast("string"), price_schema).alias("p")).select("p.*")
prices.writeStream.foreachBatch(upsert_to_mongo).option("checkpointLocation", "data/checkpoints/prices").start()
```

Spark needs the connector package `org.apache.spark:spark-sql-kafka-0-10_<scala version>:<spark version>`, matching the installed PySpark.

## MongoDB collections

The Storage Layer job [`src/storage/kafka_to_mongo.py`](../src/storage/kafka_to_mongo.py) (Spark Structured Streaming, `foreachBatch`) writes every topic into the database `free_power_hours` (`MONGO_DB`). Collection names, indexes and the Spark reader live in [`src/storage/mongo.py`](../src/storage/mongo.py); the design is explained and verified in [`notebooks/02_storage.ipynb`](../notebooks/02_storage.ipynb).

| Collection | Fed by topic | Type | `_id` | Write rule | Indexes |
|---|---|---|---|---|---|
| `prices` | `awattar.prices` | regular | Kafka key (`ts` string) | upsert, newest `ingested_at` wins | `_id`, unique `ts` |
| `weather_archive` | `openmeteo.archive` | regular | Kafka key (`location\|ts`) | upsert, newest `ingested_at` wins | `_id`, unique `location+ts`, `ts` |
| `weather_historical_forecast` | `openmeteo.historical_forecast` | regular | Kafka key (`location\|ts`) | upsert, newest `ingested_at` wins | `_id`, unique `location+ts`, `ts` |
| `weather_forecast` | `openmeteo.forecast` | regular | Kafka key (`location\|ts`) | upsert, newest `ingested_at` wins (= newest forecast poll) | `_id`, unique `location+ts`, `ts` |
| `weather_forecast_history` | `openmeteo.forecast` | time-series (`timeField=ts`, `metaField=location`, hours) | ObjectId | append; one entry per `(location, ts, issued_at)`, existing entries skipped | automatic `location+ts`, `issued_at` |
| `entsoe_forecast` | `entsoe.forecast` | regular | Kafka key (`area\|ts`) | upsert, newest `ingested_at` wins; a `null` field of a newer message does not overwrite a stored value | `_id`, unique `area+ts`, `ts` |
| `entsoe_prices` | `entsoe.prices` | regular | Kafka key (`ts` string) | upsert, newest `ingested_at` wins | `_id`, unique `ts` |
| `predictions` | `predictions.cheap_hours` | regular | Kafka key (`ts` string) | upsert, newest `scored_at` wins | `_id`, unique `ts` |
| `predictions_history` | `predictions.cheap_hours` | time-series (`timeField=ts`, `metaField=model`, hours) | ObjectId | append; one entry per `(ts, scored_at)`, existing entries skipped | automatic `model+ts`, `scored_at` |

**Fields:** the same fields as the topic message (see above), with these differences:

- All timestamp fields (`ts`, `ts_end`, `ingested_at`, `issued_at`, `forecast_issued_at`, `scored_at`) are **BSON dates in UTC**, not strings.
- `weather_forecast_history` has an extra field `lead_time_h` (float, hours) = `ts − issued_at`: how far ahead the forecast was made (negative for hours that were already past at poll time).
- Weather collections store all seven weather variables of the topic; missing values stay `null`.
- `entsoe_forecast` stores all four forecast fields; `wind_offshore_forecast_mw` is `null` for `AT`, and a field that ENTSO-E had not published yet is `null` as well. Once a value is stored, a later message with `null` in that field (e.g. a series temporarily missing from one ENTSO-E answer) does not erase it. Hours whose 15-minute slots do not cover the full hour are left out by the parser instead of being averaged.
- `predictions` / `predictions_history` store `price_model` as well (`null` in documents written before it existed). `src.predict` reads `entsoe_forecast` directly with pymongo (the load forecasts of the scored hours) to choose between the weather-only and the D+1 model.

**Why two collection types:** MongoDB 7.0 time-series collections only accept inserts (no upserts, no single-document updates, no unique indexes, not even a unique `_id`). Data that is upserted by key therefore lives in regular collections with `_id` = Kafka key; only the append-only histories use time-series collections.

**Reading into Spark** (processing layer), with the MongoDB Spark connector `org.mongodb.spark:mongo-spark-connector_2.12:10.7.0` (`SPARK_MONGO_PACKAGE`):

```python
from src.storage.mongo import get_spark_with_mongo, read_collection, PRICES, WEATHER_HISTORICAL_FORECAST

spark = get_spark_with_mongo("my-job")             # Kafka + MongoDB connectors, UTC session time zone
prices = read_collection(spark, PRICES)             # BSON dates -> Spark timestamps
munich = read_collection(spark, WEATHER_HISTORICAL_FORECAST,
                         pipeline=[{"$match": {"location": "munich"}}])   # filtered inside MongoDB
```

Run the job from the project root: `python -m src.storage.kafka_to_mongo --once` (backfill: everything in Kafka now, then exit) or without `--once` (continuous, every 30 s). Its checkpoint is `data/checkpoints/kafka_to_mongo`; writes are idempotent, so re-running or replaying from offset 0 never creates duplicates.

## Curated Parquet tables

The Processing Layer job [`src/processing/curate.py`](../src/processing/curate.py) (Spark batch, `python -m src.processing.curate`, ≈ 40 s) reads the MongoDB collections, runs the data quality checks of [`src/processing/quality.py`](../src/processing/quality.py) and writes the tables below to `data/curated/` (git-ignored, rebuilt completely on every run). They are the interface for the EDA and ML notebooks; steps, checks and decisions are documented in [`notebooks/03_processing.ipynb`](../notebooks/03_processing.ipynb).

**Common rules:** one row per **UTC hour**, key `ts` (Parquet `TIMESTAMP_MICROS`, UTC-adjusted → pandas `datetime64[us, UTC]`). Partitioned by UTC `year` (`<table>/year=2024/…parquet`, one file per year; pandas returns `year` as a categorical). Only hours with complete data: no gaps are filled and all 10 weather locations must be present. Outliers (2022 crisis spikes, −500 €/MWh hours) are real prices and kept. Local calendar columns use **Europe/Vienna**.

| Table | Rows (2026-12-02) | Period | Source | Use |
|---|---|---|---|---|
| `prices/` | 69,431 | 2019-01-01 → day-ahead end | `prices` | price analysis, savings, naive baseline |
| `weather_archive_hourly/` | 69,287 | 2019-01-01 → archive end (~6 days lag) | `weather_archive` ⋈ prices | exploratory analysis (actual weather) |
| `training/` | 42,983 | 2022-01-01 → historical-forecast end | `weather_historical_forecast` ⋈ prices | ML training / evaluation (weather-only model) |
| `grid_forecast/` | 69,456 | 2019-01-01 → end of the published forecasts (≈ end of tomorrow) | `entsoe_forecast` | D+1 model features (`src.features.grid_features`), explanatory renewable features |
| `quality_report.parquet` | ~30 | – | all four | data quality status of the snapshot |
| `test_predictions/` | 12,335 | 2025-07-01 → `training/` end | written by `notebooks/05_training.ipynb`, not by `curate` | savings analysis (model vs. naive on unseen hours) |

```python
import pandas as pd
train = pd.read_parquet("data/curated/training")                                  # pandas (pyarrow)
train_2025 = spark.read.parquet("data/curated/training").filter("year = 2025")     # Spark, prunes partitions
```

### `prices/`

| Column | Type | Description |
|---|---|---|
| `ts`, `ts_end` | timestamp (UTC) | Start / end of the delivery hour |
| `price_eur_mwh` | double | Day-ahead price, EUR/MWh (can be negative) |
| `is_negative` | bool | `price_eur_mwh <= 0` (same definition as the ML label and `p_negative`) |
| `local_time` | timestamp_ntz | Vienna wall-clock time of `ts` (no zone; pandas naive datetime) |
| `local_date` | date | Vienna calendar date |
| `hour`, `weekday`, `month` | int | Vienna local hour 0–23, weekday 0 = Monday … 6 = Sunday, month 1–12 |
| `weekend`, `holiday_at`, `holiday_de` | bool | Saturday/Sunday; national public holiday in AT / DE (`holidays` package) |
| `price_day_mean_eur_mwh` | double | Mean price of the Vienna local day (window `partitionBy(local_date)`) |
| `price_rank_in_day` | int | Rank of the hour within its local day, 1 = cheapest (`rank()` over the day) |
| `price_avg_24h_eur_mwh` | double | Trailing 24 h mean incl. this hour (time-range window) |
| `price_same_hour_last_week_eur_mwh` | double | Price exactly 168 h earlier = naive "same hour last week" baseline; null in the first week |
| `year` | int | UTC year (partition column) |

### `weather_archive_hourly/`

| Column | Type | Description |
|---|---|---|
| `ts` | timestamp (UTC) | Hour |
| `<location>_rad`, `_wind`, `_temp`, `_cloud` | double | Per location (`vienna`, `parndorf`, `linz`, `graz`, `innsbruck`, `hamburg`, `husum`, `berlin`, `munich`, `stuttgart`): `shortwave_radiation` W/m² (mean over the price hour `ts`…`ts`+1 h, i.e. the Open-Meteo value of `ts`+1 h), `wind_speed_100m` km/h, `temperature_2m` °C, `cloud_cover` %. Same names as the ML features |
| `de_solar_sum`, `de_wind_mean`, `at_solar_sum` | double | Sum of radiation Munich+Stuttgart+Berlin, mean wind Husum+Hamburg+Berlin, sum of radiation over the 5 AT locations (same definitions as the features) |
| `at_wind_mean`, `de_temp_mean`, `at_temp_mean` | double | Mean wind of the AT locations, mean temperature DE / AT |
| `price_eur_mwh`, `is_negative`, `local_time`, `local_date`, `hour`, `weekday`, `month`, `weekend`, `holiday_at`, `holiday_de`, `year` | | From `prices/` (inner join on `ts`) |

### `training/`

Output of `src.features.weather_features()` on the historical forecasts (the same function live scoring uses), joined with the price. 0 nulls.

| Column | Type | Description |
|---|---|---|
| `ts` | timestamp (UTC) | Hour |
| `<location>_rad`, `_wind`, `_temp`, `_cloud`; `de_solar_sum`, `de_wind_mean`, `at_solar_sum` | double | As in `weather_archive_hourly`, but forecast values |
| `de_solar_avg_3h`, `de_solar_avg_6h`, `de_wind_avg_3h`, `de_wind_avg_6h` | double | Trailing 3 h / 6 h means (time-range windows) |
| `de_wind_ramp_1h` | double | `de_wind_mean` minus the value exactly 1 h earlier (0 if unknown) |
| `de_solar_day_sum`, `de_solar_day_max`, `de_wind_day_mean`, `at_solar_day_sum` | double | Per UTC day |
| `hour`, `weekday`, `month` | int | Vienna local; categorical (`src.features.CALENDAR`, one-hot in training) |
| `weekend`, `holiday_at`, `holiday_de` | double | 0/1 flags (Vienna local date) |
| `price_eur_mwh` | double | Target for regression |
| `label` | double | Target for classification: 1.0 if `price_eur_mwh <= 0`, else 0.0 (≈ 2.8 % positives overall: 0.02 % in 2022, 5.1 % in 2025) |
| `year` | int | UTC year (partition column) |

Model inputs of the weather-only model W = every column except `ts`, `price_eur_mwh`, `label`, `year`: the explicit list `src.features.WEATHER_ONLY` (55 numeric; the ML notebook asserts that it equals `numeric_feature_cols(df.drop("price_eur_mwh", "label", "year"))`) + `CALENDAR` (3 categorical). Any change in `src/features.py` changes this table: re-run the job (and retrain). The grid forecasts are **not** joined in here (see `grid_forecast/`), so this table and the W model stay unchanged.

### `grid_forecast/`

ENTSO-E day-ahead forecasts of the TSOs (collection `entsoe_forecast`), one row per UTC hour with at least one value, built by `src.features.pivot_grid()` (newest message per area and hour, then one column per area and field). Hourly means of the native 15-minute values, MW. **Gaps are not filled**: a value that ENTSO-E never published stays null, and the two flags say what an hour can be used for.

| Column | Type | Description |
|---|---|---|
| `ts` | timestamp (UTC) | Hour |
| `at_load_fc_mw`, `de_load_fc_mw` | double | Day-ahead total load forecast AT / DE-LU (A65). Published ≤ 2 h before the day-ahead gate closure → **known before the auction** (D+1 model) |
| `at_solar_fc_mw`, `at_wind_onshore_fc_mw` | double | Day-ahead solar / wind onshore forecast AT (A69) |
| `de_solar_fc_mw`, `de_wind_onshore_fc_mw`, `de_wind_offshore_fc_mw` | double | Day-ahead solar / wind on- / offshore forecast DE-LU (A69). Published **after** the auction (deadline 18:00 the day before) → explanatory analysis only, never a live feature |
| `load_complete` | bool | Both load forecasts present (hour usable by the D+1 model) |
| `renewables_complete` | bool | All five wind/solar forecasts present (hour usable by the explanatory model) |
| `year` | int | UTC year (partition column) |

Known source gaps (checked in `notebooks/03_processing.ipynb`, section 4.4; quality report rows `missing_load_hours` = 50, `missing_wind_solar_hours` = 3): DE-LU load missing on the local days 22 Feb 2022 and 24 Mar 2022 (48 h) and in the first hour of the 25-hour DST-end day 2023 and 2024 (2 h); DE-LU solar / wind onshore missing in the first hour of the DST-end day 2023, 2024 and 2025 (3 h). In the ML periods (2023 →) the D+1 model therefore loses **2 training hours**, the explanatory model 1 more test hour.

**Model features** are built from this table with `src.features.grid_features()` (`D1_EXTRA`: `at_load_fc_mw`, `de_load_fc_mw`, `load_fc_total_mw`, `load_fc_day_mean_mw`, `load_fc_day_max_mw`, `load_fc_day_min_mw`, `load_fc_rel_day`; daily statistics per Vienna local day; hours without both load forecasts dropped) and `grid_renewable_features()` (`RENEWABLE_EXTRA`, explanatory only). Live scoring builds the same features from MongoDB with the same functions.

### `test_predictions/`

Written by the ML notebook [`notebooks/05_training.ipynb`](../notebooks/05_training.ipynb) (section 12), overwritten on every run; `curate` does not touch it. One row per hour of the **test period** (from `TEST_START` = 2025-07-01 to the end of `training/`). The predictions come from the final models, which were trained on 2023-01-01 → 2025-06-30 only, so every row is an out-of-sample prediction. Same common rules (UTC `ts`, `TIMESTAMP_MICROS`, partitioned by UTC `year`).

Two prediction sets: **W** (weather only, the 7-day models, every hour) and **W+L** (`_d1` columns: weather + TSO load forecast, as if predicted the day before, after the load forecast is published and before the auction). The `_d1` columns are null for an hour without a load forecast (none in the current test period).

| Column | Type | Description |
|---|---|---|
| `ts` | timestamp (UTC) | Hour |
| `local_date` | date | Vienna calendar date (from `prices/`) |
| `hour` | int | Vienna local hour 0–23 |
| `price_eur_mwh` | double | Actual day-ahead price |
| `label` | double | 1.0 if `price_eur_mwh <= 0`, else 0.0 |
| `p_negative` | double | W classifier probability (`models/cheap_hours`), as in `predictions.cheap_hours` |
| `is_negative_pred` | bool | `p_negative >= threshold` |
| `threshold` | double | Decision threshold (0.1, the live default) |
| `price_pred_eur_mwh` | double | W predicted price (`models/price_regression`) |
| `p_negative_d1` | double | W+L classifier probability. **Not used live** (it did not beat the W classifier on validation); for comparison |
| `is_negative_pred_d1` | bool | `p_negative_d1 >= threshold_d1` |
| `threshold_d1` | double | Best-F1 threshold of the W+L classifier on validation |
| `price_pred_d1_eur_mwh` | double | W+L predicted price (`models/price_regression_d1`): what the live system shows for **tomorrow's** hours |
| `price_same_hour_last_week_eur_mwh` | double | Naive baseline price (from `prices/`) |
| `naive_is_negative` | bool | Naive classification: `price_same_hour_last_week_eur_mwh <= 0` |
| `year` | int | UTC year (partition column) |

"Cheap hours" in the notebook = the 4 lowest-price hours of each complete Vienna local day; rank `price_pred_eur_mwh` (7-day model), `price_pred_d1_eur_mwh` (D+1 model) or `price_same_hour_last_week_eur_mwh` within `local_date` to get the model's / naive picks.

### `quality_report.parquet`

One row per check and source, from `quality.summary()`: `check` (e.g. `missing_hours`, `gaps`, `duplicate_keys`, `hours_with_incomplete_locations`, `null_values`, `implausible_values`, `dst_days_ok`, `outside_market_limits`, `tukey_outliers`, `resolution_not_60`, `coverage`, `overlap`, `missing_load_hours`, `missing_wind_solar_hours`), `source`, `value` (string), `ok` (bool), `note`. The two ENTSO-E gap checks document known source gaps (`ok` = true; the hours are dropped from the grid features, not filled).
