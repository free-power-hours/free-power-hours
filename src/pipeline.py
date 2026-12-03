"""Run the whole project with one command: APIs -> Kafka -> MongoDB -> Parquet -> models -> notebooks.

    python -m src.pipeline                       # all steps (first run: ~30-60 min)
    python -m src.pipeline --from curate         # start at a step (e.g. after a code change)
    python -m src.pipeline --only fetch publish  # just these steps
    python -m src.pipeline --list                # show the steps
    python -m src.pipeline live                  # demo: producer + storage job + scoring, Ctrl+C stops all

Run inside the dev container (Spark needs Java 17; Kafka and MongoDB must be up).
Each step calls the existing command-line tools of the project, so every step can
still be run by hand (the commands are printed). The pipeline stops at the first error.

Steps (in this order):

| step      | what                                                                    |
|-----------|-------------------------------------------------------------------------|
| fetch     | APIs -> raw cache data/raw/ (only missing years + the current year)     |
| publish   | raw cache -> Kafka: full history if a topic is empty, otherwise only the |
|           | current year (no 1.3 M duplicates on every run); then one live poll     |
| store     | Kafka -> MongoDB (Spark Structured Streaming, --once)                   |
| curate    | MongoDB -> quality checks -> Parquet in data/curated/ (Spark batch)     |
| train     | execute notebooks/05_training.ipynb -> models/                          |
| score     | score the live forecast (src.predict --once), store the predictions    |
| notebooks | execute all other notebooks in place (01-04, 06-08), outputs saved      |
"""
from __future__ import annotations

import argparse
import os
import shutil
import signal
import subprocess
import sys
import threading
import time
from datetime import date, timedelta

from .ingest.config import (AWATTAR_HISTORY_START, ENTSOE_HISTORY_START, ENTSOE_TOKEN, KAFKA_BOOTSTRAP,
                            MONGO_URI, PROJECT_ROOT, TOPICS)

PY = sys.executable
NOTEBOOK_DIR = PROJECT_ROOT / "notebooks"
TRAINING_NOTEBOOK = "05_training.ipynb"
HIST_FORECAST_START = "2022-01-01"   # Open-Meteo historical forecasts exist from about 2022
STEPS = ["fetch", "publish", "store", "curate", "train", "score", "notebooks"]
SPARK_STEPS = {"store", "curate", "train", "score", "notebooks"}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def run(*args: str) -> None:
    """Run one project command, print it first, stop the pipeline if it fails."""
    cmd = [PY, "-m", *args]
    print(f"\n$ python -m {' '.join(args)}", flush=True)
    t0 = time.time()
    if subprocess.run(cmd, cwd=PROJECT_ROOT).returncode != 0:
        raise SystemExit(f"\nFAILED: python -m {' '.join(args)}\n"
                         f"Fix the problem and continue with: python -m src.pipeline --from {_current_step}")
    print(f"  ({time.time() - t0:.0f} s)", flush=True)


def topic_size(topic: str) -> int:
    """Number of messages in a topic (0 if it does not exist)."""
    from confluent_kafka import Consumer, TopicPartition
    c = Consumer({"bootstrap.servers": KAFKA_BOOTSTRAP, "group.id": "pipeline-check"})
    try:
        meta = c.list_topics(timeout=10).topics.get(topic)
        if meta is None:
            return 0
        return sum(hi - lo for lo, hi in (c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
                                          for p in meta.partitions))
    finally:
        c.close()


def preflight(steps: list[str]) -> None:
    """Fail early with a clear message instead of deep inside a Spark job."""
    problems = []
    if SPARK_STEPS & set(steps) and shutil.which("java") is None:
        problems.append("Java not found: run the pipeline inside the dev container (Spark needs Java 17).")
    if {"fetch", "publish"} & set(steps) and (not ENTSOE_TOKEN or ENTSOE_TOKEN.startswith("put-your")):
        problems.append("ENTSOE_TOKEN is not set in .env (needed for the ENTSO-E source).")
    if set(steps) - {"fetch"}:
        try:
            topic_size(TOPICS["awattar"])
        except Exception as exc:
            problems.append(f"Kafka not reachable at {KAFKA_BOOTSTRAP} ({exc}). Start it: docker compose up -d")
        try:
            from pymongo import MongoClient
            MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000).admin.command("ping")
        except Exception as exc:
            problems.append(f"MongoDB not reachable at {MONGO_URI} ({exc}). Start it: docker compose up -d")
    if problems:
        raise SystemExit("Cannot start:\n  - " + "\n  - ".join(problems))


# ---------------------------------------------------------------------------
# Steps
# ---------------------------------------------------------------------------
def step_fetch() -> None:
    end = (date.today() + timedelta(days=2)).isoformat()   # includes tomorrow's prices/forecasts
    year = date.today().year
    run("src.ingest.awattar", "--start", AWATTAR_HISTORY_START, "--end", end)
    run("src.ingest.openmeteo", "--kind", "archive", "--start", AWATTAR_HISTORY_START, "--end", f"{year}-12-31")
    run("src.ingest.openmeteo", "--kind", "historical_forecast", "--start", HIST_FORECAST_START,
        "--end", f"{year}-12-31")
    run("src.ingest.entsoe", "--start", ENTSOE_HISTORY_START, "--end", end)


def step_publish() -> None:
    """Backfill each source: everything if its topic is empty, else only the current year.

    Kafka keeps every message forever, so re-sending 8 years on each run would only add
    duplicates (harmless downstream thanks to the upsert, but they fill the disk).
    The current year is re-sent because its cache file grows every day.
    """
    end = (date.today() + timedelta(days=2)).isoformat()
    this_year = f"{date.today().year}-01-01"
    jobs = [  # (topic that decides, backfill arguments, start of the full history)
        (TOPICS["awattar"], ["awattar"], AWATTAR_HISTORY_START),
        (TOPICS["openmeteo_archive"], ["openmeteo", "--kind", "archive"], AWATTAR_HISTORY_START),
        (TOPICS["openmeteo_historical_forecast"], ["openmeteo", "--kind", "historical_forecast"], HIST_FORECAST_START),
        (TOPICS["entsoe_forecast"], ["entsoe"], ENTSOE_HISTORY_START),
    ]
    for topic, args, history_start in jobs:
        n = topic_size(topic)
        start = history_start
        print(f"\n{topic}: {n:,} messages in Kafka -> backfill from {start}", flush=True)
        run("src.ingest.stream", "backfill", *args, "--start", start, "--end", end)
    # Current live forecast + newest prices/grid forecasts (needed by the scoring step and notebook 06)
    run("src.ingest.stream", "live", "--once")


def step_store() -> None:
    run("src.storage.kafka_to_mongo", "--once")


def step_curate() -> None:
    run("src.processing.curate")


def _execute_notebook(name: str) -> None:
    run("nbconvert", "--to", "notebook", "--execute", "--inplace",
        "--ExecutePreprocessor.timeout=-1", str(NOTEBOOK_DIR / name))


def step_train() -> None:
    _execute_notebook(TRAINING_NOTEBOOK)


def step_score() -> None:
    run("src.predict", "--once")
    run("src.storage.kafka_to_mongo", "--once")   # predictions.cheap_hours -> MongoDB


def step_notebooks() -> None:
    for nb in sorted(p.name for p in NOTEBOOK_DIR.glob("[0-9][0-9]_*.ipynb")):
        if nb != TRAINING_NOTEBOOK:
            _execute_notebook(nb)


STEP_FUNCS = {"fetch": step_fetch, "publish": step_publish, "store": step_store, "curate": step_curate,
              "train": step_train, "score": step_score, "notebooks": step_notebooks}
_current_step = STEPS[0]


# ---------------------------------------------------------------------------
# Live demo: three long-running processes in one terminal
# ---------------------------------------------------------------------------
def live(interval: int) -> None:
    """Producer (APIs -> Kafka), storage job (Kafka -> MongoDB) and scoring (forecast -> predictions)."""
    preflight(["store"])
    procs = {
        "producer": [PY, "-u", "-m", "src.ingest.stream", "live", "--interval", str(interval)],
        "storage ": [PY, "-u", "-m", "src.storage.kafka_to_mongo"],
        "predict ": [PY, "-u", "-m", "src.predict"],
    }
    running = {name: subprocess.Popen(cmd, cwd=PROJECT_ROOT, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                      text=True, bufsize=1, env={**os.environ, "PYTHONUNBUFFERED": "1"})
               for name, cmd in procs.items()}

    def pump(name: str, proc: subprocess.Popen) -> None:
        for line in proc.stdout:
            if line.strip() and not line.startswith("::"):   # skip Spark's package-resolver noise
                print(f"[{name}] {line}", end="", flush=True)

    for name, proc in running.items():
        threading.Thread(target=pump, args=(name, proc), daemon=True).start()
    print("Live demo running: producer every "
          f"{interval}s, storage and scoring continuously. Kafka UI: http://localhost:8080. Ctrl+C stops all.",
          flush=True)
    try:
        while all(p.poll() is None for p in running.values()):
            time.sleep(1)
        dead = [n.strip() for n, p in running.items() if p.poll() is not None]
        print(f"\nStopped because a process ended: {', '.join(dead)}")
    except KeyboardInterrupt:
        print("\nStopping ...")
    finally:
        for p in running.values():
            if p.poll() is None:
                p.send_signal(signal.SIGINT)
        for p in running.values():
            try:
                p.wait(timeout=30)
            except subprocess.TimeoutExpired:
                p.kill()


# ---------------------------------------------------------------------------
def main() -> None:
    global _current_step
    ap = argparse.ArgumentParser(description="Run the Free Power Hours pipeline",
                                 formatter_class=argparse.RawDescriptionHelpFormatter, epilog=__doc__)
    ap.add_argument("mode", nargs="?", choices=["run", "live"], default="run",
                    help="run = batch pipeline (default), live = continuous demo")
    ap.add_argument("--from", dest="start", choices=STEPS, help="start at this step")
    ap.add_argument("--to", dest="stop", choices=STEPS, help="stop after this step")
    ap.add_argument("--only", nargs="+", choices=STEPS, help="run only these steps (in pipeline order)")
    ap.add_argument("--interval", type=int, default=900, help="live mode: seconds between API polls")
    ap.add_argument("--list", action="store_true", help="list the steps and exit")
    args = ap.parse_args()

    if args.list:
        print(__doc__.split("Steps (in this order):")[1])
        return
    if args.mode == "live":
        live(args.interval)
        return

    if args.only:
        steps = [s for s in STEPS if s in args.only]
    else:
        steps = STEPS[STEPS.index(args.start or STEPS[0]): STEPS.index(args.stop or STEPS[-1]) + 1]
    preflight(steps)
    t0 = time.time()
    for i, step in enumerate(steps, 1):
        _current_step = step
        print(f"\n{'=' * 70}\n[{i}/{len(steps)}] {step}\n{'=' * 70}", flush=True)
        STEP_FUNCS[step]()
    print(f"\nPipeline done: {', '.join(steps)} in {(time.time() - t0) / 60:.1f} min")


if __name__ == "__main__":
    main()
