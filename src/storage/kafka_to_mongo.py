"""Storage job: all Kafka topics -> MongoDB, with one Spark Structured Streaming query.

Per micro-batch (foreachBatch):
1. Split the messages by topic and keep only the newest message per key
   (a backfill re-run can put the same key into one batch several times).
2. Write each partition with pymongo bulk writes:
   * upsert collections: `_id` = Kafka key, a stored document is only replaced by a
     message with the same or a newer version (`ingested_at`, `scored_at` for predictions),
     so a late, older message can never overwrite newer data;
   * history collections (time-series): insert only entries that are not stored yet.
3. Spark saves the Kafka offsets in the checkpoint, so the next run continues where this
   one stopped. Because every write is idempotent, a batch that is replayed after a crash
   changes nothing.

Timestamps are parsed by Spark and stored as real BSON dates (UTC), not as strings.

Run from the project root:
    python -m src.storage.kafka_to_mongo           # keep running, new messages every 30 s
    python -m src.storage.kafka_to_mongo --once    # backfill: everything in Kafka now, then exit
To re-read all topics from offset 0, delete data/checkpoints/kafka_to_mongo or pass a new
`--checkpoint` directory (safe: writes are idempotent, see notebooks/02_storage.ipynb).
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from itertools import islice
from pathlib import Path
from typing import Iterable, Iterator

from pymongo import InsertOne, UpdateOne
from pymongo.errors import BulkWriteError
from pyspark.sql import DataFrame, SparkSession, Window, functions as F, types as T

from ..ingest.config import ENTSOE_FORECAST_COLUMNS, KAFKA_BOOTSTRAP, PROJECT_ROOT, TOPICS, WEATHER_VARIABLES
from . import mongo

PREDICTIONS_TOPIC = "predictions.cheap_hours"   # written by src/predict.py
CHECKPOINT_DIR = PROJECT_ROOT / "data" / "checkpoints" / "kafka_to_mongo"
# A pattern instead of a fixed list: topics that do not exist yet (openmeteo.forecast,
# predictions.cheap_hours before the first live run) are picked up as soon as they appear.
TOPIC_PATTERN = (r"awattar\.prices|openmeteo\.(archive|historical_forecast|forecast)"
                 r"|entsoe\.(forecast|prices)|predictions\.cheap_hours")
BULK_SIZE = 5000
DUPLICATE_KEY = 11000
EPOCH = datetime(1970, 1, 1, tzinfo=timezone.utc)

# Fields that are timestamps; Spark parses them, pymongo stores them as BSON dates.
TS_FIELDS = {"ts", "ts_end", "ingested_at", "issued_at", "forecast_issued_at", "scored_at"}

# One schema for all topics: fields a topic does not have stay null.
_FIELD_TYPES = {
    "ts": T.TimestampType(), "ts_end": T.TimestampType(), "price_eur_mwh": T.DoubleType(),
    "resolution_min": T.IntegerType(), "location": T.StringType(), "country": T.StringType(),
    **{v: T.DoubleType() for v in WEATHER_VARIABLES},
    "area": T.StringType(), **{c: T.DoubleType() for c in ENTSOE_FORECAST_COLUMNS},
    "source": T.StringType(), "ingested_at": T.TimestampType(), "issued_at": T.TimestampType(),
    "p_negative": T.DoubleType(), "is_negative": T.BooleanType(), "threshold": T.DoubleType(),
    "price_pred_eur_mwh": T.DoubleType(),   # only when src.predict runs with a price model
    "price_model": T.StringType(),          # which price model (weather-only or D+1), with price_pred_eur_mwh
    "model": T.StringType(), "forecast_issued_at": T.TimestampType(), "scored_at": T.TimestampType(),
}
VALUE_SCHEMA = T.StructType([T.StructField(n, t) for n, t in _FIELD_TYPES.items()])

PRICE_FIELDS = ["ts", "ts_end", "price_eur_mwh", "resolution_min", "source", "ingested_at"]
WEATHER_FIELDS = ["ts", "location", "country", *WEATHER_VARIABLES, "source", "ingested_at"]
ENTSOE_FORECAST_FIELDS = ["ts", "area", *ENTSOE_FORECAST_COLUMNS, "source", "ingested_at"]
PREDICTION_FIELDS = ["ts", "p_negative", "is_negative", "price_pred_eur_mwh", "threshold", "model", "price_model",
                     "forecast_issued_at", "scored_at"]


@dataclass(frozen=True)
class Sink:
    """Which topic goes into which collection, and how.

    `version` set   -> upsert by Kafka key, the newer `version` wins.
    `identity` set  -> append-only; these fields identify one entry (to skip duplicates).
    `keep_known`    -> null fields of a newer message do not overwrite stored values
                       (ENTSO-E: a series that is temporarily missing from one answer).
    """
    topic: str
    collection: str
    fields: list[str]
    version: str | None = None
    identity: tuple[str, ...] | None = None
    keep_known: bool = False


SINKS = [
    Sink(TOPICS["awattar"], mongo.PRICES, PRICE_FIELDS, version="ingested_at"),
    Sink(TOPICS["openmeteo_archive"], mongo.WEATHER_ARCHIVE, WEATHER_FIELDS, version="ingested_at"),
    Sink(TOPICS["openmeteo_historical_forecast"], mongo.WEATHER_HISTORICAL_FORECAST, WEATHER_FIELDS,
         version="ingested_at"),
    Sink(TOPICS["openmeteo_forecast"], mongo.WEATHER_FORECAST, [*WEATHER_FIELDS, "issued_at"],
         version="ingested_at"),
    Sink(TOPICS["openmeteo_forecast"], mongo.WEATHER_FORECAST_HISTORY,
         [*WEATHER_FIELDS, "issued_at", "lead_time_h"], identity=("location", "ts", "issued_at")),
    Sink(TOPICS["entsoe_forecast"], mongo.ENTSOE_FORECAST, ENTSOE_FORECAST_FIELDS, version="ingested_at",
         keep_known=True),
    Sink(TOPICS["entsoe_prices"], mongo.ENTSOE_PRICES, PRICE_FIELDS, version="ingested_at"),
    Sink(PREDICTIONS_TOPIC, mongo.PREDICTIONS, PREDICTION_FIELDS, version="scored_at"),
    Sink(PREDICTIONS_TOPIC, mongo.PREDICTIONS_HISTORY, PREDICTION_FIELDS, identity=("ts", "scored_at")),
]


# ---------------------------------------------------------------------------
# Spark side: one micro-batch -> one deduplicated DataFrame per sink
# ---------------------------------------------------------------------------
def _prepare(batch: DataFrame, sink: Sink) -> DataFrame:
    """Rows of one topic, one row per document, timestamps as epoch milliseconds.

    Epoch ms instead of Spark timestamps: PySpark would turn timestamps into naive
    datetimes in the worker's local time zone; a number is unambiguous.
    """
    rows = batch.filter((F.col("topic") == sink.topic) & F.col("ts").isNotNull())
    if "lead_time_h" in sink.fields:   # forecast quality analysis: how far ahead was this forecast?
        rows = rows.withColumn("lead_time_h", (F.unix_timestamp("ts") - F.unix_timestamp("issued_at")) / 3600)
    if sink.version:
        rows = rows.filter(F.col(sink.version).isNotNull())
        order = [F.col(sink.version).desc(), F.col("offset").desc()]
        group = ["key"]
    else:
        rows = rows.filter(" AND ".join(f"{c} IS NOT NULL" for c in sink.identity))
        order = [F.col("offset").desc()]
        group = list(sink.identity)
    newest = Window.partitionBy(*group).orderBy(*order)
    rows = rows.withColumn("_rank", F.row_number().over(newest)).filter("_rank = 1")
    cols = [F.unix_millis(c).alias(c) if c in TS_FIELDS else F.col(c) for c in sink.fields]
    return rows.select(F.col("key").alias("_id"), *cols)


def make_writer():
    """foreachBatch function: write one micro-batch to all collections."""

    def write_batch(batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        batch.persist()
        topics = {r.topic for r in batch.select("topic").distinct().collect()}
        parts = []
        for sink in SINKS:
            if sink.topic not in topics:
                continue
            docs = _prepare(batch, sink)
            stats = docs.rdd.mapPartitions(lambda rows, s=sink: _write_partition(s, rows)).collect()
            written, skipped = sum(s[0] for s in stats), sum(s[1] for s in stats)
            parts.append(f"{sink.collection} +{written} (={skipped})")
        batch.unpersist()
        print(f"[batch {batch_id}] {datetime.now(timezone.utc):%H:%M:%S} UTC  " + ", ".join(parts), flush=True)

    return write_batch


# ---------------------------------------------------------------------------
# Python side (runs on the Spark workers): rows -> pymongo bulk writes
# ---------------------------------------------------------------------------
def _to_doc(row, fields: list[str]) -> dict:
    doc = {"_id": row["_id"]}
    for f in fields:
        v = row[f]
        doc[f] = EPOCH + timedelta(milliseconds=v) if f in TS_FIELDS and v is not None else v
    return doc


def _chunks(it: Iterable, size: int) -> Iterator[list]:
    it = iter(it)
    while chunk := list(islice(it, size)):
        yield chunk


def _write_partition(sink: Sink, rows: Iterable) -> Iterator[tuple[int, int]]:
    """Write one partition; yields (documents written/changed, documents left as they were)."""
    coll = mongo.get_db()[sink.collection]
    written = skipped = 0
    for chunk in _chunks(rows, BULK_SIZE):
        docs = [_to_doc(r, sink.fields) for r in chunk]
        w = (_upsert(coll, docs, sink.version, sink.keep_known) if sink.version
             else _append(coll, docs, sink.identity))
        written += w
        skipped += len(docs) - w
    yield written, skipped


def _upsert(coll, docs: list[dict], version: str, keep_known: bool = False) -> int:
    """Insert or replace by `_id`, but only if the stored document is not newer.

    Filter `{_id, version <= new}`: if a newer document is stored, the filter matches nothing,
    MongoDB tries to insert a new document with the same `_id` and fails with a duplicate-key
    error on `_id`. That error is the expected "keep the newer one" case and is ignored.
    A duplicate on any other unique index (e.g. `ts`) means two different keys for the same
    measurement – a real problem, so it is raised instead of being silently skipped.
    """
    ops = [UpdateOne({"_id": d["_id"], version: {"$lte": d[version]}},
                     {"$set": {k: v for k, v in d.items() if k != "_id" and not (keep_known and v is None)}},
                     upsert=True) for d in docs]
    try:
        res = coll.bulk_write(ops, ordered=False).bulk_api_result
    except BulkWriteError as e:
        if any(err["code"] != DUPLICATE_KEY or err.get("keyPattern", {"_id": 1}) != {"_id": 1}
               for err in e.details["writeErrors"]):
            raise
        res = e.details
    return res["nUpserted"] + res["nModified"]


def _append(coll, docs: list[dict], identity: tuple[str, ...]) -> int:
    """Insert entries that are not stored yet (time-series collections have no unique index).

    Only one job writes, and Spark splits a batch by `identity`, so look-up-then-insert is safe.
    """
    for d in docs:
        d.pop("_id")   # time-series: MongoDB generates the ObjectId; the identity fields are the key
    last = identity[-1]   # issued_at / scored_at: one value per forecast poll or scoring run
    seen = {tuple(e[f] for f in identity)
            for e in coll.find({last: {"$in": list({d[last] for d in docs})}}, {f: 1 for f in identity})}
    new = [d for d in docs if tuple(d[f] for f in identity) not in seen]
    if new:
        coll.bulk_write([InsertOne(d) for d in new], ordered=False)
    return len(new)


# ---------------------------------------------------------------------------
# Streaming query
# ---------------------------------------------------------------------------
def start(spark: SparkSession, once: bool = False, trigger: str = "30 seconds",
          checkpoint: str | Path = CHECKPOINT_DIR, max_offsets_per_trigger: int = 200_000):
    """Start the Kafka -> MongoDB query and return it (call `.awaitTermination()` on it)."""
    mongo.ensure_collections()
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribePattern", TOPIC_PATTERN)
           .option("startingOffsets", "earliest")
           # Topics deleted and re-created (e.g. `docker compose down -v`) must not stop the job
           .option("failOnDataLoss", "false")
           # Look for new topics every 30 s instead of the Kafka default of 5 minutes
           .option("kafka.metadata.max.age.ms", "30000")
           # Big backfills are split into several micro-batches of bounded size
           .option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
           .load())
    parsed = raw.select(F.col("key").cast("string").alias("key"), "topic", "offset",
                        F.from_json(F.col("value").cast("string"), VALUE_SCHEMA).alias("v")).select(
                        "key", "topic", "offset", "v.*")
    writer = (parsed.writeStream.queryName("kafka_to_mongo")
              .foreachBatch(make_writer())
              .option("checkpointLocation", str(checkpoint)))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime=trigger)
    return writer.start()


def main() -> None:
    ap = argparse.ArgumentParser(description="Spark Structured Streaming: Kafka topics -> MongoDB")
    ap.add_argument("--once", action="store_true", help="process everything in Kafka now, then exit (backfill)")
    ap.add_argument("--trigger", default="30 seconds", help="micro-batch interval when running continuously")
    ap.add_argument("--checkpoint", default=str(CHECKPOINT_DIR),
                    help="checkpoint directory; a new one re-reads all topics from offset 0")
    args = ap.parse_args()

    spark = mongo.get_spark_with_mongo("kafka-to-mongo")
    print(f"Kafka {KAFKA_BOOTSTRAP} -> MongoDB {mongo.MONGO_URI}/{mongo.MONGO_DB}, checkpoint {args.checkpoint}")
    print("Collections: +written (=unchanged: duplicates or older than stored)", flush=True)
    start(spark, once=args.once, trigger=args.trigger, checkpoint=args.checkpoint).awaitTermination()


if __name__ == "__main__":
    main()
