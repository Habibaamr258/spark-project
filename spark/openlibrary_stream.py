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
import contextlib
import io
import json
import os

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import StringType, StructField, StructType

# Explicit schema: the only three fields NiFi lets through. No author or IP
# fields exist in the topic, and we never ask for any.
EVENT_SCHEMA = StructType([
    StructField("id", StringType(), True),
    StructField("kind", StringType(), True),
    StructField("timestamp", StringType(), True),
])

# The same two kinds NiFi keeps. Checked again here because messages can also
# reach the topic without going through NiFi (Kafka UI, a test script).
KEPT_KINDS = ["add-book", "edit-book"]

# The numbers printed above every batch's table.
STATS = ["new", "filtered", "duplicates", "late", "counted"]


def parse_args(argv=None):
    p = argparse.ArgumentParser(description="Open Library changes per kind, per window")
    p.add_argument("--bootstrap-servers", default="localhost:9092",
                   help="Kafka broker as seen from where Spark runs (host port 9092 in our compose file)")
    p.add_argument("--topic", default="openlibrary-changes")
    p.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"],
                   help="Only used on the very first run; after that the checkpoint decides")
    p.add_argument("--window", default="1 minute", help="Tumbling event-time window length")
    p.add_argument("--watermark", default="2 minutes", help="How late an event may arrive and still be counted")
    p.add_argument("--output-mode", default="complete", choices=["append", "complete"],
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
    """Kafka `value` bytes -> one row per different change, with an event time.

    observe() counts the rows passing each point while the batch runs, without
    reading anything twice. BatchPrinter turns the counts into the batch header.
    """
    valid = (
        raw.select(F.col("value").cast("string").alias("json"))
        .observe("pulled", F.count(F.lit(1)).alias("n"))
        .select(F.from_json("json", EVENT_SCHEMA).alias("e"))
        .select("e.id", "e.kind", "e.timestamp")
        .withColumn("event_time", F.to_timestamp("timestamp"))
        # A record that isn't valid JSON, or has no id, kind or time, can't be
        # counted correctly, so it is left out rather than crashing the job.
        # isin() is also not true for a missing kind, so that is covered too.
        .filter(F.col("id").isNotNull() & F.col("kind").isin(KEPT_KINDS) & F.col("event_time").isNotNull())
        .observe("valid", F.count(F.lit(1)).alias("n"))
    )
    # NiFi forgets the ids it has seen when it restarts, so it can publish an
    # edit again much later. Spark keeps every id in its state (and so in the
    # checkpoint) and counts each one once. This comes before the watermark on
    # purpose: with one, late edits would be dropped here, even in complete mode.
    return valid.dropDuplicates(["id"]).observe("unique", F.count(F.lit(1)).alias("n"))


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


def batch_stats(progress) -> dict:
    """What happened to the messages of one batch, from Spark's progress report."""
    seen = {name: row["n"] for name, row in progress.observedMetrics.items()}
    pulled, valid, unique = (seen.get(k, 0) for k in ("pulled", "valid", "unique"))
    # Append mode drops an edit whose window is already closed. Spark reports
    # this after its partial count, so several late edits of the same kind and
    # window in one batch show as 1.
    late = sum(op.numRowsDroppedByWatermark for op in progress.stateOperators)
    return {"new": pulled, "filtered": pulled - valid, "duplicates": valid - unique,
            "late": late, "counted": unique - late}


class BatchPrinter(StreamingQueryListener):
    """Prints each batch: its numbers, the totals so far, then the table.

    Spark only knows a batch's numbers once it has finished, so save_table()
    keeps the table and onQueryProgress(), called right after, prints it all.
    The totals are kept in the checkpoint folder, so they continue after a
    restart and start from zero with a new checkpoint, like the counts do.
    """

    def __init__(self, checkpoint: str):
        self.totals_file = os.path.join(checkpoint, "batch-totals.json")
        self.tables = {}
        self.last_batch, self.totals = -1, dict.fromkeys(STATS, 0)
        if os.path.exists(self.totals_file):
            with open(self.totals_file) as f:
                saved = json.load(f)
            self.last_batch, self.totals = saved["last_batch"], saved["totals"]

    def save_table(self, batch_df: DataFrame, batch_id: int) -> None:
        # Cached so the stream runs once: reading it again would run the
        # observe() counters again and make the numbers too high.
        batch_df.persist()
        try:
            self.tables[batch_id] = self.table_text(batch_df) if batch_df.count() else ""
        finally:
            batch_df.unpersist()

    def table_text(self, batch_df: DataFrame) -> str:
        text = io.StringIO()
        with contextlib.redirect_stdout(text):
            add_percentages(batch_df).show(n=1000, truncate=False)
        return text.getvalue()

    def onQueryProgress(self, event) -> None:
        batch_id = event.progress.batchId
        table = self.tables.pop(batch_id, None)
        if table is None:
            return
        stats = batch_stats(event.progress)
        if batch_id > self.last_batch:  # a batch repeated after a crash is added once
            self.last_batch = batch_id
            self.totals = {k: self.totals[k] + stats[k] for k in STATS}
            self.save_totals()
        if table or stats["new"]:
            self.print_batch(batch_id, stats, table)

    def save_totals(self) -> None:
        with open(self.totals_file + ".tmp", "w") as f:
            json.dump({"last_batch": self.last_batch, "totals": self.totals}, f)
        os.replace(self.totals_file + ".tmp", self.totals_file)

    def print_batch(self, batch_id: int, stats: dict, table: str) -> None:
        def line(name, cells):
            return f"{name:<11}" + "".join(f"{c:>12}" for c in cells)
        print("\n".join([
            f"\n===== Batch {batch_id} =====",
            line("", STATS),
            line("This batch", stats.values()),
            line("Total", self.totals.values()),
            table or "No window to print yet: in append mode a window is printed once it closes.",
        ]), flush=True)

    # Spark requires these too.
    def onQueryStarted(self, event) -> None:
        pass

    def onQueryIdle(self, event) -> None:
        pass

    def onQueryTerminated(self, event) -> None:
        pass


def start_query(counts: DataFrame, args, printer: BatchPrinter, trigger=None):
    counts.sparkSession.streams.addListener(printer)
    writer = (
        counts.writeStream
        .outputMode(args.output_mode)
        .foreachBatch(printer.save_table)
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
    query = start_query(counts, args, BatchPrinter(args.checkpoint))
    print(f"Reading '{args.topic}' from {args.bootstrap_servers}; "
          f"{args.window} windows, {args.watermark} watermark, {args.output_mode} mode. Ctrl+C to stop.")
    query.awaitTermination()


if __name__ == "__main__":
    main()
