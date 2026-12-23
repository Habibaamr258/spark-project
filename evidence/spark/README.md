# Spark evidence (Person 4)

Recorded on 23 December 2026 with Spark 3.5.9 and Java 21, running
`spark/openlibrary_stream.py` on Kafka. Tests 1 to 5 and 7 used temporary topics,
so the right numbers are known in advance; test 6 read the real topic.

| File | What was done | Result |
|---|---|---|
| `spark-01-end-to-end.txt` | Sent the 15 records NiFi keeps from the 20-record file | **PASS:** 15 new, 15 counted |
| `spark-02-restart-and-duplicates.txt` | Stopped Spark, sent the same 15 again plus 2 new, restarted with the same checkpoint | **PASS:** continues at batch 1; 15 duplicates skipped, 2 counted, total 17 |
| `spark-03-bad-records.txt` | Sent the 15 plus 7 broken or unwanted records | **PASS:** 7 filtered, 15 counted, no crash |
| `spark-04-late-record-append.txt` | Sent a late edit in `append` mode | **PASS:** shown under `late`, not counted; each window printed once |
| `spark-05-late-record-complete.txt` | Same messages in `complete` mode | **PASS:** counted in its own window (17:03 goes from 14 to 15) |
| `spark-06-live-topic.txt` | Read the real topic from the start | **PASS:** 1702 new = 14 duplicates + 1688 counted; the console consumer gives the same numbers |
| `spark-07-own-messages.txt` | Sent messages with `send_messages.py` and Kafka UI | **PASS:** 9 new = 4 filtered + 5 counted |
| `spark-08-offline-tests.txt` | Ran `spark/tests/test_openlibrary_stream.py` (no Kafka) | **PASS:** 12 checks |
| `09-execution-plan.txt` | Printed the plan of the count (as a batch query) | 1 task reads Kafka, shuffle by id, 4 tasks, shuffle by window and kind, 4 tasks |

- `spark-*.txt` show only the job's own output and notes. The same runs with all
  of Spark's messages are in `full-logs/` (home folder shortened to `~`).
- `kafka-messages/` has the messages in the topic for each test. Tests 4 and 5 sent the same ones.
- `producer-07-own-messages.txt` shows what was sent in test 7.
- Lines starting with `#` are notes added while recording. Times are UTC, except
  Spark's own log lines and the window names in test 8, which are local time (UTC+2).

## Screenshots

One run on the real topic, 23 December 2026, `complete` mode, new checkpoint.

| Screenshot | What it shows |
|---|---|
| [Start and batch 0](Screenshot%202026-12-23%20030355.png) | The `Reading 'openlibrary-changes'` line, then 515 new = 50 filtered + 50 duplicates + 415 counted |
| [Batches 0 and 1](Screenshot%202026-12-23%20030359.png) | 33 new messages arrive and the total goes from 515 to 548 |
| [Batch 8](Screenshot%202026-12-23%20030314.png) | 667 new = 50 filtered + 50 duplicates + 567 counted |

Reading the same messages with the Kafka console consumer gives the same numbers.
They include 150 messages we sent by hand to test the job: 50 with the wrong kind
`bad_book` (filtered) and 100 test edits (counted, which is why the 00:49 window
is so high). The other 517 came from Open Library: 467 counted and 50 repeated.
