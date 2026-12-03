# Data Sources

Reference for the Data Source Layer (`src/ingest/`). All endpoints, locations and variables are defined in [`src/ingest/config.py`](../src/ingest/config.py).

| # | Source | Access | Content | Status |
|---|---|---|---|---|
| 1 | aWATTar | REST/JSON, free, no key | Austrian day-ahead spot prices | Ready |
| 2 | Open-Meteo | REST/JSON, free, no key, CC BY 4.0 | Hourly weather, 10 AT/DE locations | Ready |
| 3 | ENTSO-E Transparency Platform | REST/XML, free security token (in `.env`) | TSO day-ahead load and wind/solar forecasts (AT, DE-LU), AT day-ahead prices | Ready |
| 4 | Public holidays (`holidays` package) | Python library | AT and DE holidays as demand features | Ready (`src/features.py`) |

---

## 1. aWATTar – day-ahead prices

- **Docs:** https://www.awattar.at/services/api
- **Endpoint:** `GET https://api.awattar.at/v1/marketdata?start=<epoch ms>&end=<epoch ms>`
- **Response:**
  ```json
  {"object": "list", "url": "/at/v1/marketdata",
   "data": [{"start_timestamp": 1714521600000, "end_timestamp": 1714525200000,
             "marketprice": 49.47, "unit": "Eur/MWh"}]}
  ```
- **History:** available at least back to 2019. Tomorrow's prices are published once a day, around 13:00 CET.
- **Fair use:** ~100 requests/day. The API returns a **full year in one request**, so we fetch one request per year. The full history 2019–today is 8 requests.
- **Cache:** `data/raw/awattar/YYYY.json`. The current year is always re-fetched.
- **Resolution:** the EPEX day-ahead market switched to 15-minute products on 1 Oct 2025, but aWATTar still returns **hourly** values (verified for Nov 2025). Each record carries `resolution_min`, so a change would be visible immediately.
- **Negative prices:** they occur and are valid. This is the core of our topic.

## 2. Open-Meteo – weather

- **Docs:** https://open-meteo.com/en/docs
- **Three endpoints, three purposes:**

  | Kind (`--kind`) | Endpoint | Content | Used for |
  |---|---|---|---|
  | `archive` | `archive-api.open-meteo.com/v1/archive` | Actual past weather (ERA5 reanalysis), lags ~5 days | Exploration, correlations |
  | `historical_forecast` | `historical-forecast-api.open-meteo.com/v1/forecast` | What weather models *forecast* back then (≈ 2022 onward) | **ML training** – the model must learn from forecasts, as it will in real use |
  | `forecast` | `api.open-meteo.com/v1/forecast` | Live forecast (we request 7 days, `OPENMETEO_FORECAST_DAYS`) | "Tomorrow's cheap hours" demo |

- **Parameters:** `latitude`, `longitude` (comma-separated: all 10 locations in one request), `hourly=<variables>`, `start_date`, `end_date` (inclusive), `timezone=UTC`.
- **Response:** one object per location, in the order requested. The `hourly` block is column-oriented (one list per variable) and maps directly to a DataFrame.
- **Rate limits (free tier):** 600 calls/min, 5,000/hour, 10,000/day. Large requests count as several calls (per location, per 2 weeks, per 10 variables), so one year × 10 locations is a few hundred calls. `http.py` waits 65 s on HTTP 429.
- **Cache:** `data/raw/openmeteo/<kind>/YYYY.json`

### Variables

| Variable | Unit | Why |
|---|---|---|
| `temperature_2m` | °C | Heating/cooling demand |
| `shortwave_radiation` | W/m² | Global irradiance → solar output |
| `direct_radiation` | W/m² | Direct component of irradiance |
| `cloud_cover` | % | Solar output |
| `wind_speed_10m` | km/h | Surface wind |
| `wind_speed_100m` | km/h | Hub height → wind turbine output |
| `precipitation` | mm | Run-of-river hydro (delayed effect) |

### Locations

| Key | Country | Lat | Lon | Why |
|---|---|---|---|---|
| vienna | AT | 48.21 | 16.37 | Largest AT demand centre |
| parndorf | AT | 47.99 | 16.86 | AT wind cluster (Burgenland) |
| linz | AT | 48.31 | 14.29 | Industry, Upper Austria |
| graz | AT | 47.07 | 15.44 | Southern AT, solar |
| innsbruck | AT | 47.27 | 11.39 | Alpine, hydro region |
| hamburg | DE | 53.55 | 10.00 | DE north, onshore wind |
| husum | DE | 54.48 | 9.05 | DE North Sea coast wind |
| berlin | DE | 52.52 | 13.40 | DE north-east, wind + solar |
| munich | DE | 48.14 | 11.58 | DE south, solar |
| stuttgart | DE | 48.78 | 9.18 | DE south-west, solar |

**Why German weather?** Austria and Germany were one price zone until October 2018 and remain strongly interconnected, so German solar and wind output strongly influences Austrian prices.

## 3. ENTSO-E – TSO day-ahead forecasts and prices

- **Docs:** [Transparency Platform RESTful API guide](https://transparency.entsoe.eu/content/static_content/Static%20content/web%20api/Guide.html)
- **Endpoint:** `GET https://web-api.tp.entsoe.eu/api?securityToken=<token>&documentType=…&periodStart=yyyyMMddHHmm&periodEnd=yyyyMMddHHmm` (times in UTC)
- **Token:** free, personal, in `.env` as `ENTSOE_TOKEN` (template `.env.example`). It is a query parameter, so it would appear in every URL: `src/ingest/http.py` masks it in all printed messages and errors, the cache stores the parameters **without** it, and the notebooks never print a request URL.
- **Client:** `src/ingest/entsoe.py`, plain `requests` + Python's built-in `xml.etree.ElementTree` (no extra dependency).
- **Areas (EIC codes):** AT `10YAT-APG------L`, DE-LU `10Y1001A1001A82H` (Germany-Luxembourg, the big neighbouring market that sets the price level)

| Kind (`ENTSOE_KINDS`) | Request | Areas | Content | Native resolution |
|---|---|---|---|---|
| `load_forecast` | `documentType=A65`, `processType=A01`, `outBiddingZone_Domain` | AT, DE-LU | Day-ahead total load forecast (MW) | 15 min |
| `wind_solar_forecast` | `documentType=A69`, `processType=A01`, `in_Domain` | AT, DE-LU | Day-ahead generation forecast: solar (`psrType` B16), wind offshore (B18, DE-LU only), wind onshore (B19) (MW) | 15 min |
| `prices` | `documentType=A44`, `in_Domain` = `out_Domain` | AT | Day-ahead prices (EUR/MWh), cross-check for aWATTar | 60 min until 30 Sep 2025, then 15 min |

- **Response:** XML. `GL_MarketDocument` (load, wind/solar) or `Publication_MarketDocument` (prices) → `TimeSeries` (one per production type / price sequence) → `Period` (`timeInterval` start/end in UTC, `resolution` e.g. `PT15M`) → `Point` (`position`, `quantity` or `price.amount`). The timestamp of a point is `start + (position − 1) × resolution`. Curve type `A03` omits points whose value does not change: a point is valid until the next listed position or the end of the period (filled forward by the parser). No data → `Acknowledgement_MarketDocument` with reason code `999` (empty result, not an error).
- **Hourly values:** all other project data is hourly, so `to_forecast()` / `to_prices()` average the four quarter-hours of each UTC hour (MW stays MW = mean power; the hourly price after the switch to 15-minute products is the mean of the four quarter-hour prices).
- **Tidy output:** `to_forecast()` → one row per `(area, ts)` with `load_forecast_mw`, `solar_forecast_mw`, `wind_onshore_forecast_mw`, `wind_offshore_forecast_mw` (null where an area has none); `to_prices()` → `ts`, `ts_end`, `price_eur_mwh`, `resolution_min` like aWATTar. Kafka topics `entsoe.forecast` / `entsoe.prices`, see [data-contract.md](data-contract.md).
- **Limits:** max. one year per request, ~400 requests/min per token (we use far less). One request per kind, area and calendar year: the full history 2019–2026 is **40 requests** (≈ 15 min: the API needs 10–60 s for a year of 15-minute data). The live feed (`stream live`) makes 5 small requests per poll (yesterday → day after tomorrow).
- **Cache:** `data/raw/entsoe/<kind>/<area>/YYYY.json` (XML text unmodified in `payload`, plus `source`, `fetched_at`, `area`, `params` without the token; ≈ 280 MB for 2019–2026 because the XML is verbose, git-ignored). The current year is always re-fetched.

### Publication timing: which forecast is known before the auction?

The day-ahead auction for tomorrow closes at **12:00 CET** (gate closure). A model that is meant to help *before* the auction may only use data that is published by then. Checked live on 30 Nov 2026 at 14:04 CET (after gate closure and after the prices were published):

| Tomorrow's … | AT | DE-LU | Rule (EU regulation 543/2013) |
|---|---|---|---|
| Total load forecast (A65) | available | available | ≤ 2 h **before** gate closure (Art. 6.1.b) |
| Wind & solar forecast (A69) | available | **not yet published** (0 points) | by **18:00** the day before (Art. 14.1.d) |

So only the **load forecast** is guaranteed to exist before the auction. The wind/solar forecast exists before the delivery day, but for DE-LU typically only after the auction. The live producer therefore sends a forecast row as soon as any field is known and re-sends it when more fields arrive; every message carries its own `ingested_at`, so the modelling step can decide which fields were really known at prediction time. (Historical rows from the backfill were all ingested at once, long after publication, so the timing has to come from this rule, not from `ingested_at`.)

### Data coverage (2019-01-01 → 2026-12-01, fetched 2026-11-30)

Hourly rows after aggregation (a full year has 8,760 / 8,784 hours):

| Area | Field | 2019–2021 | 2022 | 2023 | 2024 | 2025 | 2026 (to 1 Dec) |
|---|---|---|---|---|---|---|---|
| AT | load, solar, wind onshore | complete | complete | complete | complete | complete | complete |
| AT | wind offshore | – (none in AT) | – | – | – | – | – |
| DE-LU | load | complete | 8,712 (−48) | 8,759 (−1) | 8,783 (−1) | complete | complete |
| DE-LU | solar, wind onshore | complete | complete | 8,759 (−1) | 8,783 (−1) | 8,759 (−1) | complete until today |
| DE-LU | wind offshore | complete | complete | complete | complete | complete | complete until today |

- **Native resolution:** every load and wind/solar series is 15 min over the whole period (no resolution change). AT reports solar (B16) and wind onshore (B19) only, DE-LU additionally wind offshore (B18).
- **Gaps are in the source, not in the parser** (the raw XML has the same number of missing quarter-hours): DE-LU load is missing for the whole local days 22 Feb 2022 and 24 Mar 2022, and for one hour – the first hour of the 25-hour local day at the end of daylight saving time – on 29 Oct 2023 and 27 Oct 2024 (solar/wind onshore on 29 Oct 2023, 27 Oct 2024 and 26 Oct 2025). Gaps are not filled.
- **DST:** apart from these single hours, every DST switch day is complete; all times are UTC, so 23 h / 25 h local days need no special handling.
- **Plausibility:** no negative values. Ranges: AT load 3.9–10.3 GW, DE-LU load 30.9–78.2 GW, DE-LU solar forecast up to 58 GW.
- **Ahead of time:** on 30 Nov 2026 (afternoon) the AT load forecast already reached 2 Dec, DE-LU load and AT wind/solar 1 Dec, DE-LU wind/solar only 30 Nov (see the publication timing above).

### Cross-check: ENTSO-E prices vs. aWATTar

For Austria, ENTSO-E publishes **two** day-ahead price series (`classificationSequence` position 1 and 2). Compared hour by hour with aWATTar (69,383 hours, 2019-01-01 → 2026-11-30):

| Series | Native resolution | Hours within 0.01 €/MWh of aWATTar |
|---|---|---|
| Sequence 1 | 60 min until 30 Sep 2025, 15 min from 1 Oct 2025 | **69,358 of 69,383 = 99.96 %** (2019–2023, 2025, 2026: 100 %) |
| Sequence 2 | 15 min throughout | 0.34 % → a different auction (most likely the Austrian EXAA auction), not used |

- Sequence 1 is the coupled European day-ahead auction (SDAC), the one aWATTar reports; it is what `to_prices()` returns. No hour is missing on either side.
- Since the switch to 15-minute products, aWATTar's hourly price is the **mean of the four quarter-hour prices** (largest difference 0.0075 €/MWh = rounding to two decimals).
- The only real differences are **25 hours**:
  - all **24 hours of the delivery day 26 June 2024** (22:00 UTC on 25 June → 21:00 UTC on 26 June), up to 169 €/MWh apart. That day the European market coupling was partially decoupled after a technical incident at EPEX SPOT. aWATTar shows very different prices (7 hours at exactly 200.00 €/MWh, several around −45 to −65 €/MWh), apparently the result of EPEX's separate fallback auction, while ENTSO-E shows a smooth profile (74–130 €/MWh) from the coupled auction;
  - one hour on 4 Oct 2024, 20:00 UTC: aWATTar 90.00, ENTSO-E 99.90 €/MWh (looks like a typo/correction in one of the sources).

  Market incidents, not parser errors – and a good example of why two sources for the same number are useful (veracity). The ML label keeps using aWATTar (the source used so far; the 25 hours change nothing material).

## Raw cache format

Every cached file wraps the **unmodified** API response with metadata (data lineage):

```json
{"source": "awattar", "fetched_at": "2026-11-19T13:40:00+00:00",
 "params": {"start": 1546300800000, "end": 1577836800000, "year": 2019},
 "payload": { ...exact API response... }}
```

Open-Meteo files also contain `location_keys` (the order of locations in `payload`). ENTSO-E files contain `area`, and `payload` is the XML response as one string; their `params` never include the security token.

## Data quality checks (implemented in `src/processing/quality.py`, results in [03_processing](../notebooks/03_processing.ipynb))

Results of the full run (data until 2026-11-30, 26/26 checks passed):

| Check | Result |
|---|---|
| Completeness | 0 missing hours: prices 69,383 h (2019-01-01 → 2026-11-30), archive 69,240 h × 10 locations, historical forecast 42,936 h × 10 locations (2022-01-01 →) |
| Duplicate keys | 0 in all sources |
| Locations / nulls | all 10 locations present every hour, 0 nulls in the 7 weather variables |
| Daylight saving time | all switch days OK: local days have 23/25 hours, UTC hours are continuous and unique |
| Weather plausibility | 0 values outside the plausible ranges |
| Price outliers | 1,369 hours outside 3×IQR (1,258 of them in 2022, peak 919.64 €/MWh); all within market limits (−500 / 4,000) → real auction results, kept |
| Resolution | always 60 min |
| Coverage | historical forecasts only from 2022 → the ML training period starts there |
