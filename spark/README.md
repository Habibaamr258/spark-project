# Spark Structured Streaming (Person 4)

`openlibrary_stream.py` reads the `openlibrary-changes` topic, counts changes
per kind in 1-minute event-time windows, and prints each kind's percentage of
its window.

## Run it

Needs: JDK 21 (`JAVA_HOME` set), Python 3, and Spark. Tested with Spark 3.5.9
(used for the evidence) and 4.0.5. Kafka must be up
(`docker compose up -d`) and NiFi publishing to the topic.

```bash
# Spark 3.5.9 (Scala 2.12)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/openlibrary_stream.py

# Spark 4.0.5 (Scala 2.13)
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.5 \
  spark/openlibrary_stream.py
```

If `conf/spark-env.sh` in your Spark folder sets `JAVA_HOME`, it wins over the one
in your shell. Put `SPARK_ENV_LOADED=1` before the command to skip that file.

The `--packages` version must match `spark-submit --version` exactly
(the `_2.12` or `_2.13` part is the Scala version of your Spark). Spark runs on the host, so
it uses the host listener `localhost:9092`; NiFi inside Docker uses `kafka:29092`.

For the demo, use `complete` mode to see numbers straight away. It is also needed
for the 20-record fallback file: in `append` mode its windows never close, so
nothing is printed.

```bash
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/openlibrary_stream.py --output-mode complete
```

Options: `--bootstrap-servers`, `--topic`, `--starting-offsets earliest|latest`,
`--window`, `--watermark`, `--output-mode append|complete`, `--trigger`,
`--checkpoint`. Delete the checkpoint folder to start again from scratch, and
always after recreating Kafka.

## Offline test (no Kafka needed)

```bash
python spark/tests/test_openlibrary_stream.py
```

Feeds the 15 records NiFi keeps from `recentchanges_20.json` through the same
code, and checks: 15 counted (7 add-book, 8 edit-book), shares add to 100%
per window, a bad line and a record without a kind are skipped, a restart with
the same checkpoint doesn't count anything twice, and append mode prints each
window once after it closes.

## Choices to explain

- **startingOffsets = earliest:** on the very first run we read everything
  NiFi has already published, so nothing is missed. After that the checkpoint
  holds the offsets and this option is ignored.
- **Explicit schema with `from_json`:** only `id`, `kind`, `timestamp`; a
  message that doesn't fit becomes null and is filtered out instead of
  crashing the job.
- **Event time + UTC:** windows use the time the edit happened on Open
  Library, not when Spark saw it. The session time zone is UTC because the
  API's timestamps are UTC with no zone.
- **Watermark (2 minutes):** Spark waits up to 2 minutes for late events,
  then closes the window, prints it and drops its state, so memory doesn't
  grow forever. One NiFi poll covers about 1.5 minutes of edits, so 2 minutes
  is enough.
- **Percentages in `foreachBatch`:** a streaming query can't run a second
  aggregation (the window total) on top of the first (count per kind). Inside
  `foreachBatch` each micro-batch is a normal DataFrame, so we sum per window
  with a window function and divide.
- **Output mode append (default):** a window is printed once, when final, with
  all its kinds together, so the percentages are exact. Update mode would send
  only the kinds that changed, so the window total in that batch would be
  wrong. `complete` reprints every window each batch (good for a demo, but
  its state is never cleaned).
- **Checkpoint:** stores Kafka offsets and the window counts. Restarting with
  the same folder carries on where it stopped.
- **Duplicates after a restart:** Spark's checkpoint means Spark itself does
  not re-read old messages. Duplicates come from NiFi: its DetectDuplicate
  cache lives in memory, so after a NiFi restart it forgets the ids it saw and
  can publish the same change again. Also, foreachBatch output is
  at-least-once: if Spark crashes mid-batch, that batch is printed again.
