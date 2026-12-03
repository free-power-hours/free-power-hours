"""Live scoring: weather forecasts from Kafka -> negative-price probabilities back to Kafka.

Reads `openmeteo.forecast` with Spark Structured Streaming, builds features with the
same functions as training (src/features.py), applies the saved models and writes one
message per hour to `predictions.cheap_hours`. If the price model from training exists
(models/price_regression), every message also gets the predicted price.

Two horizons (see notebooks/05_training.ipynb, section 9):
* **weather-only models** (`models/cheap_hours`, `models/price_regression`): every hour of the
  7-day forecast;
* **D+1 models** (optional: `models/cheap_hours_d1`, `models/price_regression_d1`, saved only if
  they beat the weather-only model on validation): weather + the TSOs' day-ahead **load
  forecast** (ENTSO-E). The load forecast is published before the day-ahead auction, but only
  for today and tomorrow. For every scored hour whose AT and DE-LU load forecasts are in
  MongoDB `entsoe_forecast`, the D+1 model is used, otherwise the weather-only one. The
  fields `model` / `price_model` of each message say which model produced it. (The storage job
  `src.storage.kafka_to_mongo` must run for new load forecasts to reach MongoDB.)

Run from the project root (needs the trained model in models/cheap_hours, from notebooks/05_training.ipynb):
    python -m src.predict                     # keep running, score each new forecast poll
    python -m src.predict --once              # score what is in the topic now, then exit
                                              # (fresh checkpoint: from offset 0; otherwise: since the last run)
    python -m src.predict --from-beginning    # continuous, but first re-score the forecasts already in the topic

Feed it with the live producer in another terminal:
    python -m src.ingest.stream live --interval 900
"""
from __future__ import annotations

import argparse
from datetime import datetime, timedelta, timezone
from functools import reduce

from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import DataFrame, SparkSession, functions as F

from .features import (D1_EXTRA, GRID_AREAS, GRID_SCHEMA, LOCS, WEATHER_SCHEMA, grid_features, parse_kafka,
                       pivot_grid, weather_features)
from .ingest.config import KAFKA_BOOTSTRAP as BOOT, OPENMETEO_FORECAST_DAYS, PROJECT_ROOT, TOPICS
from .spark import get_spark
from .storage.mongo import ENTSOE_FORECAST, get_db

OUTPUT_TOPIC = "predictions.cheap_hours"
MODEL_DIR = PROJECT_ROOT / "models" / "cheap_hours"
PRICE_MODEL_DIR = PROJECT_ROOT / "models" / "price_regression"   # optional
D1_MODEL_DIR = PROJECT_ROOT / "models" / "cheap_hours_d1"              # optional, hours with a load forecast
D1_PRICE_MODEL_DIR = PROJECT_ROOT / "models" / "price_regression_d1"   # optional, hours with a load forecast
DEFAULT_THRESHOLD = 0.1   # best F1 on the validation period, see notebooks/05_training.ipynb
D1_THRESHOLD = 0.1        # only used if models/cheap_hours_d1 exists (best F1 of the W+L classifier on validation)
CHECKPOINT_DIR = PROJECT_ROOT / "data" / "checkpoints" / "predict"
ISO = "yyyy-MM-dd'T'HH:mm:ssxxx"   # session time zone is UTC -> 2026-11-20T13:00:00+00:00, as in the data contract
ISO_MS = "yyyy-MM-dd'T'HH:mm:ss.SSSxxx"   # forecast_issued_at keeps milliseconds, so it joins with the stored issued_at
POLL_ROWS = len(LOCS) * 24 * OPENMETEO_FORECAST_DAYS   # messages in one complete forecast poll (1,680)


def read_load_forecast(spark: SparkSession, first: datetime, last: datetime) -> DataFrame | None:
    """D+1 features (`grid_features()`) from MongoDB `entsoe_forecast` for the hours [first, last].

    A small pymongo query (two areas x ~10 days = a few hundred documents) instead of a
    Spark read: it runs once per forecast poll inside foreachBatch. One extra day on each
    side, so the daily statistics (Vienna local day) are computed over whole days, as in
    training. Returns None if no load forecast is stored for the period.
    """
    fields = GRID_SCHEMA.fieldNames()
    docs = get_db()[ENTSOE_FORECAST].find(
        {"ts": {"$gte": first - timedelta(days=1), "$lte": last + timedelta(days=1)},
         "area": {"$in": list(GRID_AREAS)}, "load_forecast_mw": {"$ne": None}},
        {"_id": 0, **{f: 1 for f in fields}})
    rows = [tuple(d.get(f) for f in fields) for d in docs]   # tz-aware UTC datetimes from pymongo
    if not rows:
        return None
    grid = grid_features(pivot_grid(spark.createDataFrame(rows, GRID_SCHEMA)))
    return grid.filter(F.col("ts").between(first, last)).select("ts", *D1_EXTRA)


def make_scorer(model: PipelineModel, threshold: float, price_model: PipelineModel | None = None,
                d1_model: PipelineModel | None = None, d1_threshold: float = D1_THRESHOLD,
                d1_price_model: PipelineModel | None = None):
    """foreachBatch function: score one micro-batch of forecast rows.

    `price_model` (optional) adds `price_pred_eur_mwh`; without it the field is left out.
    `d1_model` / `d1_price_model` (optional) replace the weather-only models for the hours
    whose TSO load forecast (AT and DE-LU) is in MongoDB; each message names the models used.

    Only **complete forecast polls** are scored. The producer sends one poll as 1,680
    messages in time order, and a trigger can fire in the middle of that burst. Features
    built from half a poll would be wrong (daily sums and rolling windows would only see
    part of the data), so the rows of a poll that is still arriving are kept on the driver
    and scored together with the rest of the poll in the next micro-batch. An incomplete
    poll that is older than a complete one is dropped: the newer forecast replaces it anyway.
    """
    pending: list = []   # rows of a poll that was still arriving when the last micro-batch ended

    def score(batch: DataFrame, batch_id: int) -> None:
        if pending:
            batch = batch.unionByName(batch.sparkSession.createDataFrame(pending, WEATHER_SCHEMA))
            pending.clear()
        sizes = {r["issued_at"]: r["count"] for r in batch.groupBy("issued_at").count().collect()
                 if r["issued_at"] is not None}
        complete = [t for t, n in sizes.items() if n >= POLL_ROWS]
        newest_complete = max(complete, default=None)
        waiting = [t for t, n in sizes.items()
                   if n < POLL_ROWS and (newest_complete is None or t > newest_complete)]
        if waiting:
            pending.extend(batch.filter(F.col("issued_at").isin(waiting)).collect())
            print(f"[batch {batch_id}] {sum(sizes[t] for t in waiting)} rows of a forecast poll still arriving, "
                  "scored with the next batch")
        if not complete:
            return
        wx = batch.filter(F.col("issued_at").isin(complete))
        # Format timestamps inside Spark (UTC session) so the result is the same on any machine
        span = wx.agg(F.date_format(F.max("issued_at"), ISO_MS), F.unix_timestamp(F.min("ts")),
                      F.unix_timestamp(F.max("ts"))).first()
        issued_at = span[0]

        features = weather_features(wx)
        # Split the hours: with a TSO load forecast -> D+1 models, without -> weather-only models
        parts = [(features, False)]
        if d1_model is not None or d1_price_model is not None:
            first, last = (datetime.fromtimestamp(t, tz=timezone.utc) for t in span[1:])
            try:
                grid = read_load_forecast(batch.sparkSession, first, last)
            except Exception as exc:   # MongoDB down: score this poll with the weather-only models
                print(f"[batch {batch_id}] load forecast not available ({type(exc).__name__}), "
                      "using the weather-only models for all hours")
                grid = None
            if grid is not None:
                parts = [(features.join(grid, "ts"), True),
                         (features.join(grid.select("ts"), "ts", "left_anti"), False)]
        price_cols = ["price_pred_eur_mwh", "price_model"] if price_model is not None else []
        out_cols = ["ts", "p_negative", "is_negative", "threshold", "model", *price_cols]
        preds = reduce(DataFrame.unionByName, [apply_models(df, d1).select(*out_cols) for df, d1 in parts]).cache()

        (preds.select(F.date_format("ts", ISO).alias("key"),
                      F.to_json(F.struct(
                          F.date_format("ts", ISO).alias("ts"),
                          "p_negative", "is_negative", *price_cols[:1], "threshold", "model", *price_cols[1:],
                          F.lit(issued_at).alias("forecast_issued_at"),
                          F.date_format(F.current_timestamp(), ISO).alias("scored_at"),
                      )).alias("value"))
              .write.format("kafka").option("kafka.bootstrap.servers", BOOT)
              .option("topic", OUTPUT_TOPIC).save())

        _print_summary(preds, batch_id, issued_at)
        preds.unpersist()

    def apply_models(features: DataFrame, d1: bool) -> DataFrame:
        """Classifier (+ price model) for one group of hours; adds the threshold and the model names."""
        use_clf = d1 and d1_model is not None
        clf, thr, clf_name = ((d1_model, d1_threshold, D1_MODEL_DIR.name) if use_clf
                              else (model, threshold, MODEL_DIR.name))
        preds = (clf.transform(features)
                 .withColumn("p_negative", F.round(vector_to_array("probability")[1], 4))
                 .withColumn("is_negative", F.col("p_negative") >= thr)
                 .withColumn("threshold", F.lit(thr))
                 .withColumn("model", F.lit(clf_name)))
        if price_model is not None:
            use_price = d1 and d1_price_model is not None
            pm, pm_name = ((d1_price_model, D1_PRICE_MODEL_DIR.name) if use_price
                           else (price_model, PRICE_MODEL_DIR.name))
            # Both pipelines create the same helper columns (features, num, ...), so the price
            # model gets the original feature columns again, plus the classifier result.
            preds = (pm.transform(preds.select(*features.columns, "p_negative", "is_negative", "threshold", "model"))
                     .withColumn("price_pred_eur_mwh", F.round("prediction", 2))
                     .withColumn("price_model", F.lit(pm_name)))
        return preds

    return score


def _print_summary(preds: DataFrame, batch_id: int, issued_at: str) -> None:
    local = F.from_utc_timestamp("ts", "Europe/Vienna")
    rows = (preds.filter(F.col("ts") >= F.date_trunc("hour", F.current_timestamp()))
                 .withColumn("local", F.date_format(local, "EEE dd.MM. HH:00"))
                 .orderBy("ts").collect())
    hits = [r for r in rows if r.is_negative]
    print(f"\n[batch {batch_id}] forecast issued {issued_at}: "
          f"{len(rows)} upcoming hours scored, {len(hits)} with p_negative >= threshold (Vienna time)")
    model_cols = ["model", "price_model"] if "price_model" in preds.columns else ["model"]
    for combo in sorted({tuple(r[c] for c in model_cols) for r in rows}):
        used = [r for r in rows if tuple(r[c] for c in model_cols) == combo]
        print(f"   {' + '.join(combo)}: {len(used)} hours, {used[0].local} -> {used[-1].local}")
    for r in hits:
        price = f"  price ~ {r.price_pred_eur_mwh:.0f} EUR/MWh" if "price_pred_eur_mwh" in preds.columns else ""
        print(f"   {r.local}  p_negative = {r.p_negative:.2f} (threshold {r.threshold}){price}")


def main() -> None:
    ap = argparse.ArgumentParser(description="Score live weather forecasts with the trained model")
    ap.add_argument("--threshold", type=float, default=DEFAULT_THRESHOLD,
                    help=f"probability from which an hour counts as negative (default {DEFAULT_THRESHOLD})")
    ap.add_argument("--threshold-d1", type=float, default=D1_THRESHOLD,
                    help=f"threshold of the D+1 classifier, if models/cheap_hours_d1 exists (default {D1_THRESHOLD})")
    ap.add_argument("--once", action="store_true",
                    help="process what is in the topic now, then exit (fresh checkpoint: from offset 0)")
    ap.add_argument("--from-beginning", action="store_true",
                    help="start at offset 0 instead of new messages (only for a fresh checkpoint)")
    ap.add_argument("--trigger", default="30 seconds", help="micro-batch interval (default 30 seconds)")
    args = ap.parse_args()

    if not MODEL_DIR.exists():
        raise SystemExit(f"No model at {MODEL_DIR}. Run notebooks/05_training.ipynb first.")

    spark = get_spark("predict-cheap-hours", shuffle_partitions=8)   # tiny batches: fewer tasks = faster
    model = PipelineModel.load(str(MODEL_DIR))
    price_model = PipelineModel.load(str(PRICE_MODEL_DIR)) if PRICE_MODEL_DIR.exists() else None
    d1_model = PipelineModel.load(str(D1_MODEL_DIR)) if D1_MODEL_DIR.exists() else None
    # The D+1 price model covers only 1-2 days, so it is used next to the weather-only one
    d1_price_model = (PipelineModel.load(str(D1_PRICE_MODEL_DIR))
                      if D1_PRICE_MODEL_DIR.exists() and price_model is not None else None)

    raw = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOT)
           .option("subscribe", TOPICS["openmeteo_forecast"])
           # Only used without a checkpoint; afterwards Spark continues where it stopped
           .option("startingOffsets", "earliest" if args.from_beginning or args.once else "latest")
           .load())
    writer = (parse_kafka(raw, WEATHER_SCHEMA).writeStream
              .foreachBatch(make_scorer(model, args.threshold, price_model, d1_model, args.threshold_d1,
                                        d1_price_model))
              .option("checkpointLocation", str(CHECKPOINT_DIR)))
    writer = writer.trigger(availableNow=True) if args.once else writer.trigger(processingTime=args.trigger)

    d1_clf = f"D+1 (threshold {args.threshold_d1})" if d1_model else "weather-only"
    print(f"Scoring {TOPICS['openmeteo_forecast']} -> {OUTPUT_TOPIC} (Kafka {BOOT}, threshold {args.threshold}, "
          f"price model: {'yes' if price_model else 'no'}); hours with a TSO load forecast: "
          f"classifier {d1_clf}, price model {'D+1' if d1_price_model else 'weather-only'}")
    writer.start().awaitTermination()


if __name__ == "__main__":
    main()
