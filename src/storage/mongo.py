"""MongoDB helpers: one place for the connection, the collection names and their indexes.

The streaming job (src/storage/kafka_to_mongo.py) writes the collections; the processing
layer reads them into Spark with `read_collection()`.

Design (details and the evidence in notebooks/02_storage.ipynb):
* Data that is *upserted* (latest value per Kafka key) lives in **regular collections**
  with `_id` = Kafka key. MongoDB 7.0 time-series collections reject upserts,
  single-document updates and unique indexes, so they cannot hold "latest value per key".
* Data that is only *appended* (every forecast / prediction ever made) lives in
  **time-series collections**: compressed buckets per series, fast range queries on `ts`.
"""
from __future__ import annotations

import json
from functools import lru_cache
from typing import TYPE_CHECKING

from pymongo import ASCENDING, MongoClient
from pymongo.database import Database

from ..ingest.config import MONGO_DB, MONGO_URI, SPARK_MONGO_PACKAGE

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession
    from pyspark.sql import types as T

# ---------------------------------------------------------------------------
# Collection names (one place, so producers of queries and the job agree)
# ---------------------------------------------------------------------------
PRICES = "prices"                                            # awattar.prices, latest per ts
WEATHER_ARCHIVE = "weather_archive"                          # openmeteo.archive, latest per location|ts
WEATHER_HISTORICAL_FORECAST = "weather_historical_forecast"  # openmeteo.historical_forecast, latest per location|ts
WEATHER_FORECAST = "weather_forecast"                        # openmeteo.forecast, newest forecast per location|ts
WEATHER_FORECAST_HISTORY = "weather_forecast_history"        # openmeteo.forecast, every poll (time-series)
ENTSOE_FORECAST = "entsoe_forecast"                          # entsoe.forecast, latest per area|ts
ENTSOE_PRICES = "entsoe_prices"                              # entsoe.prices, latest per ts
PREDICTIONS = "predictions"                                  # predictions.cheap_hours, latest per ts
PREDICTIONS_HISTORY = "predictions_history"                  # predictions.cheap_hours, every scoring (time-series)

COLLECTIONS = [PRICES, WEATHER_ARCHIVE, WEATHER_HISTORICAL_FORECAST, WEATHER_FORECAST,
               WEATHER_FORECAST_HISTORY, ENTSOE_FORECAST, ENTSOE_PRICES, PREDICTIONS, PREDICTIONS_HISTORY]

# Append-only collections. metaField = what identifies one series (MongoDB groups
# documents with the same meta value into compressed buckets ordered by time).
TIME_SERIES = {
    WEATHER_FORECAST_HISTORY: {"timeField": "ts", "metaField": "location", "granularity": "hours"},
    PREDICTIONS_HISTORY:      {"timeField": "ts", "metaField": "model", "granularity": "hours"},
}

# Secondary indexes: (fields, unique). `_id` is always indexed and unique in regular collections.
# Unique (location, ts) is a safety net: one document per hour and location, whatever the key format.
# Time-series collections get an automatic (metaField, timeField) index; unique indexes are not allowed there.
INDEXES: dict[str, list[tuple[list[tuple[str, int]], bool]]] = {
    PRICES:                      [([("ts", ASCENDING)], True)],
    WEATHER_ARCHIVE:             [([("location", ASCENDING), ("ts", ASCENDING)], True), ([("ts", ASCENDING)], False)],
    WEATHER_HISTORICAL_FORECAST: [([("location", ASCENDING), ("ts", ASCENDING)], True), ([("ts", ASCENDING)], False)],
    WEATHER_FORECAST:            [([("location", ASCENDING), ("ts", ASCENDING)], True), ([("ts", ASCENDING)], False)],
    WEATHER_FORECAST_HISTORY:    [([("issued_at", ASCENDING)], False)],   # duplicate check per poll, lead-time queries
    ENTSOE_FORECAST:             [([("area", ASCENDING), ("ts", ASCENDING)], True), ([("ts", ASCENDING)], False)],
    ENTSOE_PRICES:               [([("ts", ASCENDING)], True)],
    PREDICTIONS:                [([("ts", ASCENDING)], True)],
    PREDICTIONS_HISTORY:         [([("scored_at", ASCENDING)], False)],
}


@lru_cache(maxsize=None)
def get_client(uri: str = MONGO_URI) -> MongoClient:
    """One shared client per process (it is a connection pool, creating many is wasteful).

    `tz_aware=True`: dates come back as UTC-aware datetimes instead of naive ones.
    """
    return MongoClient(uri, tz_aware=True)


def get_db(uri: str = MONGO_URI, name: str = MONGO_DB) -> Database:
    return get_client(uri)[name]


def ensure_collections(db: Database | None = None) -> None:
    """Create the time-series collections and all indexes. Safe to call on every start.

    Time-series collections must be created explicitly (a plain insert would create a
    regular collection); everything else MongoDB would create on first insert anyway.
    """
    db = get_db() if db is None else db
    existing = set(db.list_collection_names())
    for name, options in TIME_SERIES.items():
        if name not in existing:
            db.create_collection(name, timeseries=options)
    for name, indexes in INDEXES.items():
        for keys, unique in indexes:
            db[name].create_index(keys, unique=unique)


# ---------------------------------------------------------------------------
# Spark access (processing layer)
# ---------------------------------------------------------------------------
def get_spark_with_mongo(app_name: str, shuffle_partitions: int = 16) -> "SparkSession":
    """`src.spark.get_spark` plus the MongoDB connector (Kafka connector is included as well)."""
    from ..spark import get_spark
    return get_spark(app_name, packages=[SPARK_MONGO_PACKAGE], shuffle_partitions=shuffle_partitions)


def read_collection(spark: "SparkSession", name: str, pipeline: list[dict] | None = None,
                    schema: "T.StructType | None" = None, drop_id: bool = False) -> "DataFrame":
    """Read a MongoDB collection into a Spark DataFrame with the official connector.

    * `pipeline`: optional aggregation pipeline that runs *inside MongoDB* before the data
      reaches Spark (e.g. `[{"$match": {"ts": {"$gte": {"$date": "2023-01-01T00:00:00Z"}}}}]`,
      extended JSON for dates). Spark also pushes simple `.filter()`s down by itself.
    * `schema`: optional; otherwise the connector infers it from a sample of documents.
    * BSON dates arrive as Spark `timestamp` (shown in UTC with the session time zone of get_spark).

    The session must have been started with the connector, e.g. via `get_spark_with_mongo()`.
    """
    if "mongo-spark-connector" not in spark.conf.get("spark.jars.packages", ""):
        raise RuntimeError("Spark session has no MongoDB connector. Start it with "
                           "get_spark_with_mongo() or get_spark(..., packages=[SPARK_MONGO_PACKAGE]) "
                           "before any other SparkSession is created.")
    reader = (spark.read.format("mongodb")
              .option("connection.uri", MONGO_URI)
              .option("database", MONGO_DB)
              .option("collection", name))
    if pipeline:
        reader = reader.option("aggregation.pipeline", json.dumps(pipeline))
    if schema is not None:
        reader = reader.schema(schema)
    df = reader.load()
    return df.drop("_id") if drop_id else df
