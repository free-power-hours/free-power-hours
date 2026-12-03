"""Read the MongoDB collections into Spark with fixed schemas.

Explicit schemas instead of the connector's sample-based inference: every run gets the
same column types, and only the fields we need travel from MongoDB to Spark.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from ..features import GRID_SCHEMA
from ..storage.mongo import ENTSOE_FORECAST, PRICES, read_collection

# The seven Open-Meteo variables stored per location and hour (see docs/data-contract.md)
WEATHER_VARIABLES = ["temperature_2m", "shortwave_radiation", "direct_radiation", "cloud_cover",
                     "wind_speed_10m", "wind_speed_100m", "precipitation"]

PRICE_SCHEMA = T.StructType([
    T.StructField("ts", T.TimestampType()), T.StructField("ts_end", T.TimestampType()),
    T.StructField("price_eur_mwh", T.DoubleType()), T.StructField("resolution_min", T.IntegerType()),
    T.StructField("source", T.StringType()), T.StructField("ingested_at", T.TimestampType())])

WEATHER_SCHEMA = T.StructType([
    T.StructField("ts", T.TimestampType()), T.StructField("location", T.StringType()),
    T.StructField("country", T.StringType()),
    *[T.StructField(v, T.DoubleType()) for v in WEATHER_VARIABLES],
    T.StructField("source", T.StringType()), T.StructField("ingested_at", T.TimestampType()),
    T.StructField("issued_at", T.TimestampType())])   # only set in the live forecast collections


def read_prices(spark: SparkSession) -> DataFrame:
    """`prices` collection: one row per hour (latest version per `ts`, enforced by MongoDB `_id`)."""
    return read_collection(spark, PRICES, schema=PRICE_SCHEMA)


def read_weather(spark: SparkSession, collection: str) -> DataFrame:
    """A weather collection (long format): one row per location and hour."""
    return read_collection(spark, collection, schema=WEATHER_SCHEMA)


def read_entsoe_forecast(spark: SparkSession) -> DataFrame:
    """`entsoe_forecast` collection (long): one row per area (AT, DE_LU) and hour, four forecast fields."""
    return read_collection(spark, ENTSOE_FORECAST, schema=GRID_SCHEMA)
