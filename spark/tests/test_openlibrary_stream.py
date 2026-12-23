"""
Offline tests for spark/openlibrary_stream.py.

They run the job's own parsing, windowing and percentage code on the team's
saved fallback data, with a folder of JSON lines standing in for the Kafka
topic (one line = one Kafka message). No Kafka broker is needed.

    python spark/tests/test_openlibrary_stream.py
"""
import json
import os
import shutil
import sys
import tempfile
import time
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
SPARK_DIR = os.path.dirname(HERE)
REPO = os.path.dirname(SPARK_DIR)
sys.path.insert(0, SPARK_DIR)

import openlibrary_stream as job  # noqa: E402

FIXTURE = os.path.join(REPO, "nifi-data", "fallback", "recentchanges_20.json")
KEPT_KINDS = {"add-book", "edit-book"}  # what NiFi's RouteOnAttribute lets through


def nifi_output(records):
    """What NiFi publishes: kept kinds only, and only id/kind/timestamp."""
    return [
        {"id": r["id"], "kind": r["kind"], "timestamp": r["timestamp"]}
        for r in records if r.get("kind") in KEPT_KINDS
    ]


def write_messages(folder, name, records, extra_lines=()):
    os.makedirs(folder, exist_ok=True)
    with open(os.path.join(folder, name), "w") as f:
        for r in records:
            f.write(json.dumps(r) + "\n")
        for line in extra_lines:
            f.write(line + "\n")


class RecordingPrinter(job.BatchPrinter):
    """The real printer, which also keeps the rows and numbers for checking."""

    def __init__(self, checkpoint):
        super().__init__(checkpoint)
        self.rows, self.stats, self.batch_id = [], {}, None

    def save_table(self, batch_df, batch_id):
        self.batch_id = batch_id
        super().save_table(batch_df, batch_id)

    def table_text(self, batch_df):
        self.rows.extend((self.batch_id, r.asDict()) for r in job.add_percentages(batch_df).collect())
        return super().table_text(batch_df)

    def print_batch(self, batch_id, stats, table):
        super().print_batch(batch_id, stats, table)
        self.stats[batch_id] = stats


def run_once(spark, source, checkpoint, mode):
    """Run the query until the folder is drained; return the printer."""
    args = job.parse_args(["--output-mode", mode, "--checkpoint", checkpoint])
    raw = spark.readStream.format("text").load(source)  # column `value`, like Kafka
    counts = job.windowed_counts(job.parse_events(raw), args.window, args.watermark)
    printer = RecordingPrinter(checkpoint)
    job.start_query(counts, args, printer, trigger={"availableNow": True}).awaitTermination()
    for _ in range(50):  # Spark reports progress just after the batch ends
        if not printer.tables:
            break
        time.sleep(0.2)
    spark.streams.removeListener(printer)
    return printer


def latest_by_window(rows):
    """Complete mode reprints everything; keep the last batch's view."""
    last = max(b for b, _ in rows)
    out = defaultdict(dict)
    for b, r in rows:
        if b == last:
            out[str(r["window_start"])][r["kind"]] = r
    return out


def numbers(new, filtered, duplicates, late, counted):
    return dict(zip(job.STATS, (new, filtered, duplicates, late, counted)))


def check(cond, msg):
    print(("PASS  " if cond else "FAIL  ") + msg)
    if not cond:
        raise SystemExit(1)


def main():
    with open(FIXTURE) as f:
        fixture = json.load(f)
    kept = nifi_output(fixture)
    check(len(fixture) == 20 and len(kept) == 15, "fixture: 20 records in, 15 kept by the NiFi filter")

    spark = job.build_spark("OpenLibraryEditsTest")
    spark.sparkContext.setLogLevel("ERROR")
    work = tempfile.mkdtemp(prefix="ol-spark-test-")
    try:
        # 1. End-to-end counts and percentages (complete mode). One bad line,
        #    one record with no kind and two kinds we don't want must be
        #    skipped, not counted.
        src, ckpt = os.path.join(work, "t1"), os.path.join(work, "t1-ckpt")
        write_messages(src, "batch1.jsonl", kept,
                       extra_lines=["not json",
                                    json.dumps({"id": "x", "timestamp": "2026-12-09T17:03:40"}),
                                    json.dumps({"id": "y", "kind": "bad-book", "timestamp": "2026-12-09T17:03:40"}),
                                    json.dumps({"id": "z", "kind": "new-account", "timestamp": "2026-12-09T17:03:40"})])
        run = run_once(spark, src, ckpt, "complete")
        view = latest_by_window(run.rows)
        total = sum(r["count"] for w in view.values() for r in w.values())
        by_kind = defaultdict(int)
        for w in view.values():
            for k, r in w.items():
                by_kind[k] += r["count"]
        check(total == 15, f"end-to-end: Spark counted {total} of the 15 kept records")
        check(run.stats == {0: numbers(19, 4, 0, 0, 15)}, f"numbers: {run.stats[0]}")
        check(dict(by_kind) == {"add-book": 7, "edit-book": 8}, f"per kind: {dict(by_kind)}")
        for start, w in sorted(view.items()):
            pct = sum(r["percent"] for r in w.values())
            check(abs(pct - 100) < 0.05, f"window {start}: shares add up to {pct:.2f}%")

        # 2. Restart with the same checkpoint: old messages are not re-read,
        #    edits sent again are not counted again, and the totals continue.
        extra = [{"id": "900000001", "kind": "edit-book", "timestamp": "2026-12-09T17:04:30"},
                 {"id": "900000002", "kind": "add-book", "timestamp": "2026-12-09T17:04:40"}]
        write_messages(src, "batch2.jsonl", extra + kept[:3] + extra[:1])  # 3 old edits again, 1 new one twice
        run = run_once(spark, src, ckpt, "complete")
        view = latest_by_window(run.rows)
        total = sum(r["count"] for w in view.values() for r in w.values())
        check(total == 17, f"restart: total is {total} (15 + 2 new), nothing counted twice")
        check(run.stats == {1: numbers(6, 0, 4, 0, 2)}, f"numbers after restart: {run.stats[1]}")
        check(run.totals == numbers(25, 4, 4, 0, 17), f"totals after restart: {run.totals}")

        # 3. Append mode: a window is printed once, only after the watermark
        #    passes its end, with every kind present.
        src, ckpt = os.path.join(work, "t3"), os.path.join(work, "t3-ckpt")
        write_messages(src, "batch1.jsonl", kept)
        first = run_once(spark, src, ckpt, "append").rows
        check(first == [], "append: nothing printed while the windows are still open")
        later = [{"id": "900000003", "kind": "edit-book", "timestamp": "2026-12-09T17:10:05"}]
        write_messages(src, "batch2.jsonl", later)
        second = run_once(spark, src, ckpt, "append").rows
        if not second:  # watermark moves at the end of a batch; one more run emits
            second = run_once(spark, src, ckpt, "append").rows
        windows = defaultdict(list)
        for _, r in second:
            windows[str(r["window_start"])].append(r)
        printed = sum(r["count"] for rs in windows.values() for r in rs)
        check(printed == 15 and "2026-12-09 17:10:00" not in windows,
              f"append: closed windows printed once ({printed} records), 17:10 window still open")
        write_messages(src, "batch3.jsonl", [{"id": "900000004", "kind": "edit-book", "timestamp": "2026-12-09T17:03:30"}])
        run = run_once(spark, src, ckpt, "append")
        check(run.rows == [] and run.totals == numbers(17, 0, 0, 1, 16),
              f"append: a late edit is dropped and shown as late: {run.totals}")
    finally:
        spark.stop()
        shutil.rmtree(work, ignore_errors=True)
    print("\nAll tests passed.")


if __name__ == "__main__":
    main()
