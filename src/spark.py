"""Shared Spark helpers: one way to start a session and to batch-read a Kafka topic.

Used by the jobs in src/ and by the notebooks, so connector versions and the
UTC session time zone are set in exactly one place.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from .features import parse_kafka
from .ingest.config import KAFKA_BOOTSTRAP, SPARK_KAFKA_PACKAGE


def get_spark(app_name: str, packages: list[str] | None = None, shuffle_partitions: int = 16) -> SparkSession:
    """SparkSession with the Kafka connector (plus any extra `packages`) and UTC as session time zone."""
    pkgs = [SPARK_KAFKA_PACKAGE, *(packages or [])]
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.jars.packages", ",".join(pkgs))
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
             .config("spark.ui.showConsoleProgress", "false")   # no progress bars in notebook output
             .getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")   # hide Spark's harmless WARN messages
    return spark


def read_topic(spark: SparkSession, topic: str, schema: T.StructType) -> DataFrame:
    """Batch-read a whole Kafka topic (offset 0 -> latest) and parse the JSON values."""
    raw = (spark.read.format("kafka").option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
           .option("subscribe", topic).option("startingOffsets", "earliest").load())
    return parse_kafka(raw, schema)
