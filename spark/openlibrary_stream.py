"""
Project 24 - Open Library Edits
Spark Structured Streaming job (Person 4).

Reads the JSON records that NiFi publishes to the Kafka topic
`openlibrary-changes` ({"id", "kind", "timestamp"} only), counts changes per
kind in event-time windows and prints each kind's share of its window.

Run (from the repo root, with Kafka up and the topic filled by NiFi):

    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
      spark/openlibrary_stream.py

The connector version must match the installed Spark version exactly
(check with `spark-submit --version`). For Spark 4.0.5, which is built for Scala
2.13, use spark-sql-kafka-0-10_2.13:4.0.5. Both run on the course's JDK 21.
"""

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

# Explicit schema: the only three fields NiFi lets through. No author or IP
# fields exist in the topic, and we never ask for any.
EVENT_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("kind", StringType(), True),
    StructField("timestamp", StringType(), True),
])


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Open Library changes per kind, per window")
    p.add_argument("--bootstrap-servers", default="localhost:9092",
                   help="Kafka broker as seen from where Spark runs (host port 9092 in our compose file)")
    p.add_argument("--topic", default="openlibrary-changes")
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                   help="Only used on the very first run; after that the checkpoint decides")
    p.add_argument("--window", default="1 minute", help="Tumbling event-time window length")
    p.add_argument("--watermark", default="2 minutes", help="How late an event may arrive and still be counted")
    p.add_argument("--output-mode", default="append", choices=["append", "complete"],
                   help="append: each window printed once, when final. complete: all windows reprinted every batch")
    p.add_argument("--trigger", default="30 seconds", help="Micro-batch interval")
    p.add_argument("--checkpoint", default="checkpoints/openlibrary-changes",
                   help="Keep the same folder across restarts to resume from the saved offsets and state")
    return p.parse_args(argv)


def build_spark(app_name="OpenLibraryEdits"):
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        # Open Library timestamps have no time zone and are UTC. Pin the
        # session to UTC so windows don't shift with the laptop's clock.
        .config("spark.sql.session.timeZone", "UTC")
        # One local machine: a few shuffle partitions keep each batch fast.
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )


def read_kafka(spark, args) -> DataFrame:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", args.starting_offsets)
        .load()
    )


def parse_events(raw: DataFrame) -> DataFrame:
    """Kafka `value` bytes -> one row per change with an event-time column."""
    return (
        raw.select(F.col("value").cast("string").alias("json"))
        .select(F.from_json("json", EVENT_SCHEMA).alias("e"))
        .select("e.id", "e.kind", "e.timestamp")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        # A record that isn't valid JSON, or has no kind or time, can't be
        # placed in a window, so it is left out rather than crashing the job.
        .filter(F.col("kind").isNotNull() & F.col("event_time").isNotNull())
    )


def windowed_counts(events: DataFrame, window: str, watermark: str) -> DataFrame:
    """Required output: number of changes per kind in each window."""
    return (
        events
        .withWatermark("event_time", watermark)
        .groupBy(F.window("event_time", window).alias("w"), F.col("kind"))
        .count()
    )


def add_percentages(batch_df: DataFrame) -> DataFrame:
    """Runs inside foreachBatch on a normal (static) DataFrame.

    A streaming query can't aggregate the result of another aggregation, so
    the window total and each kind's share are computed per micro-batch here.
    This is exact because, in both output modes we allow, a window's rows for
    every kind arrive together in the same batch.
    """
    per_window = Window.partitionBy("window_start", "window_end")
    return (
        batch_df
        .select(
            F.col("w.start").alias("window_start"),
            F.col("w.end").alias("window_end"),
            "kind",
            "count",
        )
        .withColumn("window_total", F.sum("count").over(per_window))
        .withColumn("percent", F.round(F.col("count") * 100.0 / F.col("window_total"), 2))
        .orderBy("window_start", F.desc("count"), "kind")
    )


def print_batch(batch_df: DataFrame, batch_id: int) -> None:
    if batch_df.isEmpty():
        return
    result = add_percentages(batch_df)
    print(f"\n===== Batch {batch_id} =====")
    result.show(n=1000, truncate=False)


def start_query(counts: DataFrame, args, sink=print_batch, trigger=None):
    writer = (
        counts.writeStream
        .outputMode(args.output_mode)
        .foreachBatch(sink)
        .option("checkpointLocation", args.checkpoint)
    )
    if trigger is None:
        writer = writer.trigger(processingTime=args.trigger)
    else:
        writer = writer.trigger(**trigger)
    return writer.queryName("openlibrary_kind_share").start()


def main(argv=None):
    args = parse_args(argv)
    spark = build_spark()
    spark.sparkContext.setLogLevel("WARN")

    events = parse_events(read_kafka(spark, args))
    counts = windowed_counts(events, args.window, args.watermark)
    query = start_query(counts, args)
    print(f"Reading '{args.topic}' from {args.bootstrap_servers}; "
          f"{args.window} windows, {args.watermark} watermark, {args.output_mode} mode. Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
