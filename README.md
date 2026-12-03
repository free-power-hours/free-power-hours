*Final Project – Big Data Analytics*

# Free Power Hours

*Predicting Cheap and Negative Electricity Prices in Austria from the Weather*

Electricity on the Austrian day-ahead market is becoming more volatile and negative more often. On sunny, windy weekends, prices regularly drop below zero, while still evenings can be very expensive. We want to find out which weather patterns drive these price swings, and whether tomorrow's weather forecast is enough to predict the cheap hours. Then we translate the result into concrete savings for households with a dynamic tariff (EV charging, heat pump).

> **Key story:** "When the sun shines and the wind blows, electricity is free. Can we see it coming?"

## Team

| Name | Main Responsibility |
|---|---|
| Scheder Marcel | Data Source Layer (APIs, scraping, data quality) |
| Trappl Paul | Data Storage & Processing (MongoDB, Spark pipeline) |
| Yilmaz Tarik | Analytics & Presentation (ML model, visualizations, story) |

*GitHub Repository:* https://github.com/free-power-hours/free-power-hours

## Overview

**APIs → Python producers → Kafka → Spark Structured Streaming → MongoDB → Spark batch → Parquet → Spark MLlib → live scoring → Jupyter notebooks**

| Layer | What | Notebook |
|---|---|---|
| ① Data Source | aWATTar prices, Open-Meteo weather (10 AT/DE locations: archive, historical forecasts, live forecast), ENTSO-E grid forecasts (load, wind/solar) and prices for AT/DE-LU, AT/DE public holidays | [01_data_sources](notebooks/01_data_sources.ipynb) |
| Streaming | Kafka topics as the hand-over between the layers; backfill + live producer every 15 min | [01](notebooks/01_data_sources.ipynb), [02](notebooks/02_storage.ipynb) |
| ② Storage | MongoDB: collections keyed by the Kafka key (upsert) + time-series collections for forecast/prediction history | [02_storage](notebooks/02_storage.ipynb) |
| ③ Processing | Spark batch: data quality checks, cleaning, joins, window features → Parquet | [03_processing](notebooks/03_processing.ipynb) |
| ③ Analytics | Exploration; classification "price ≤ 0" + price regression with Spark MLlib, compared with a naive baseline | [04_exploration](notebooks/04_exploration.ipynb), [05_training](notebooks/05_training.ipynb) |
| ④ Output | Live 7-day "free power hours" chart, savings calculator, story + Big Data reflection | [06_live_prediction](notebooks/06_live_prediction.ipynb), [07_savings](notebooks/07_savings.ipynb), [08_story](notebooks/08_story.ipynb) |

| Documentation | Content |
|---|---|
| [docs/project-plan.md](docs/project-plan.md) | Procedure, expected output, milestones, risks |
| [docs/architecture.md](docs/architecture.md) | Diagram, which tool does what, why Kafka, how the producer works, infrastructure |
| [docs/data-contract.md](docs/data-contract.md) | Kafka topics, keys and message formats (the interface between the layers) |
| [docs/data-sources.md](docs/data-sources.md) | Endpoints, parameters, rate limits, locations, variables, quirks |
| [notebooks/](notebooks/) | The graded documentation: code, explanations and results per layer |

## Getting Started

### Option A – VS Code Dev Container (recommended)

Requirements: Docker Desktop and the VS Code extension **Dev Containers**.

1. Open the folder in VS Code → `F1` → **Dev Containers: Reopen in Container**. The first build takes a few minutes. It starts MongoDB, Kafka and Kafka UI, provides Python 3.12 and Java 17 (for PySpark), and installs `requirements.txt`.
2. `.env` is created from `.env.example` if it is missing. Put your ENTSO-E security token there (`ENTSOE_TOKEN=...`, free after registering at the ENTSO-E Transparency Platform); aWATTar and Open-Meteo need no key.
3. Open `notebooks/01_data_sources.ipynb` and select the kernel **Python 3.12 (/usr/local/bin/python)**.

### Option B – Local Python + Docker services

```bash
cp .env.example .env              # add the ENTSO-E token (never commit .env)
docker compose up -d              # MongoDB (27017), Kafka (9094), Kafka UI (http://localhost:8080)
python -m venv .venv
.venv\Scripts\activate            # Windows  (macOS/Linux: source .venv/bin/activate)
pip install -r requirements.txt
jupyter lab
```

### Running everything with one command

Inside the dev container (Spark needs Java; MongoDB and Kafka must be running):

```bash
python -m src.pipeline                 # all steps: fetch → publish → store → curate → train → score → notebooks
python -m src.pipeline --from curate   # continue from a step (e.g. after a code change in the processing layer)
python -m src.pipeline --only fetch    # single steps; --list shows all steps
python -m src.pipeline live            # live demo: producer + storage job + scoring in one terminal, Ctrl+C stops all
```

| Step | What happens | Command it runs |
|---|---|---|
| `fetch` | APIs → raw cache `data/raw/` (only missing years and the current year are requested) | `src.ingest.awattar`, `src.ingest.openmeteo` (archive, historical_forecast), `src.ingest.entsoe` |
| `publish` | Raw cache → Kafka: full history if a topic is empty, otherwise only the current year; then one live poll | `src.ingest.stream backfill …`, `src.ingest.stream live --once` |
| `store` | Kafka → MongoDB (Spark Structured Streaming, upsert by key) | `src.storage.kafka_to_mongo --once` |
| `curate` | MongoDB → 30 quality checks → curated Parquet in `data/curated/` | `src.processing.curate` |
| `train` | Executes `notebooks/05_training.ipynb` → models in `models/` | `nbconvert --execute` |
| `score` | Scores the current forecast, stores the predictions | `src.predict --once`, `src.storage.kafka_to_mongo --once` |
| `notebooks` | Executes the other notebooks (01–04, 06–08) in place, outputs saved | `nbconvert --execute` |

The first run takes about 30–60 minutes. The pipeline prints every command, stops at the first error and tells you which `--from` step to continue with.

### Running the steps by hand

```bash
# 1) APIs → raw cache data/raw/ (re-runs make no API calls for complete years)
python -m src.ingest.awattar   --start 2019-01-01 --end 2027-01-01
python -m src.ingest.openmeteo --kind archive             --start 2019-01-01 --end 2026-12-31
python -m src.ingest.openmeteo --kind historical_forecast --start 2022-01-01 --end 2026-12-31
python -m src.ingest.entsoe    --start 2019-01-01 --end 2027-01-01      # needs ENTSOE_TOKEN in .env

# 2) Raw cache → Kafka
python -m src.ingest.stream backfill awattar   --start 2019-01-01 --end 2027-01-01
python -m src.ingest.stream backfill openmeteo --kind archive             --start 2019-01-01 --end 2026-12-31
python -m src.ingest.stream backfill openmeteo --kind historical_forecast --start 2022-01-01 --end 2026-12-31
python -m src.ingest.stream backfill entsoe    --start 2019-01-01 --end 2027-01-01

# 3) Live feed: new prices, weather and grid forecasts every 15 min (Ctrl+C to stop; --once = one poll)
python -m src.ingest.stream live --interval 900

# 4) Kafka → MongoDB (Spark Structured Streaming, upsert by key); --once = process what is there, then stop
python -m src.storage.kafka_to_mongo --once

# 5) MongoDB → quality checks, cleaning, features → Parquet in data/curated/
python -m src.processing.curate
```

6. Run [notebooks/05_training.ipynb](notebooks/05_training.ipynb). It trains on `data/curated/training/` (time-based split: train 2023–2024, validation 2025-H1, test from 2025-07), compares the models with a naive baseline and saves the chosen classifier to `models/cheap_hours` and the price model to `models/price_regression`.
7. With the live feed (step 3) running, start the scoring job, and keep the storage job running so predictions also land in MongoDB (or all three at once: `python -m src.pipeline live`):

```bash
python -m src.predict                    # scores every new forecast -> topic predictions.cheap_hours
python -m src.predict --once --from-beginning   # score the forecasts already in Kafka, then exit
python -m src.storage.kafka_to_mongo     # continuous: stores new prices, forecasts and predictions
```

Training and live scoring use the same feature code ([src/features.py](src/features.py)), so the live model sees the same columns as in training. The job prints the upcoming hours with `p_negative` at or above the threshold (default 0.1, chosen on the validation period; change with `--threshold`).

8. Open [notebooks/06_live_prediction.ipynb](notebooks/06_live_prediction.ipynb): a chart of the next 7 days (probability per hour, predicted and actual prices) and a replay of an unseen summer week. Set `LIVE_ROUNDS = None` in the last cell to refresh every minute.

> **Kafka data location:** Kafka stores its log on the `kafka-data` volume (`KAFKA_LOG_DIRS` in `docker-compose.yml`). A Kafka container created before that setting kept its data in `/tmp` inside the container and lost it when re-created. If your topics are empty, delete `data/checkpoints/` and run `python -m src.pipeline --from publish`. MongoDB keeps its data, and the upsert makes the replay idempotent.

## Repository Structure

```
docker-compose.yml   all services: MongoDB, Kafka, Kafka UI, dev container, optional Jupyter/Spark
.devcontainer/       VS Code Dev Container configuration
docs/                team documentation (architecture, data contract, data sources)
src/ingest/          Data Source Layer: config, API clients, Kafka producer, stream CLI
src/storage/         Storage Layer: MongoDB collections, Spark streaming job Kafka -> MongoDB
src/processing/      Processing Layer: quality checks, Spark batch job MongoDB -> Parquet
src/features.py      feature engineering (incl. window features, holidays), shared by training and live scoring
src/spark.py         shared Spark session (connectors, UTC) and Kafka reader
src/predict.py       live scoring job: openmeteo.forecast -> models -> predictions.cheap_hours
src/pipeline.py      runs all steps with one command (python -m src.pipeline), and the live demo
notebooks/           01_data_sources … 08_story (one per layer/step, executed with outputs)
models/              trained Spark ML models (regenerated by 05_training, git-ignored)
data/raw/            raw API responses with fetch metadata (cache, git-ignored)
data/curated/        curated Parquet tables (regenerated by src.processing.curate, git-ignored)
data/checkpoints/    Spark streaming checkpoints (git-ignored)
```

## Required Components – Checklist

| Requirement | How we cover it |
|---|---|
| ≥ 2 data sources | aWATTar, Open-Meteo (3 endpoints), ENTSO-E Transparency Platform (load and wind/solar forecasts, day-ahead prices), public holiday calendar |
| Web API / scraping | REST APIs (aWATTar; Open-Meteo archive, historical forecast and forecast) |
| NoSQL | MongoDB: keyed collections + time-series collections |
| Spark | Structured Streaming (Kafka → MongoDB, live scoring), batch processing with window functions, MLlib |
| Machine learning | Classification (price ≤ 0) + price regression; time-based split, naive baseline, "4 cheapest hours per day" |
| Streaming (extra) | Kafka topics + live producer + live scoring with Spark Structured Streaming |

## Libraries

Pinned in [requirements.txt](requirements.txt): `requests`, `pandas`, `numpy`, `matplotlib`, `python-dotenv`, `confluent-kafka`, `jupyterlab`, `ipykernel`, `nbconvert`, `pyspark`, `pymongo`, `holidays`, `pyarrow`, `plotly`. The Spark connectors for Kafka and MongoDB are downloaded by Spark on first start (versions in [src/ingest/config.py](src/ingest/config.py)).
