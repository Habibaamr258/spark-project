# Test results

All six tests were run on 22 December 2026 on one clean stack: NiFi 1.28.1 on
JDK 21, Kafka 4.1.1, and Spark 3.5.9 (Scala 2.12) on JDK 17 in WSL2. They ran in
the order below, so the Kafka total grows from one test to the next.
Screenshots are in [`screenshots/`](screenshots/), raw output in [`logs/`](logs/).

| Test | Result | Kafka messages after it |
|---|---|---:|
| 1. End-to-end | PASS | 15 |
| 2. Filter | PASS | 17 |
| 3. Source | PASS | 116 |
| 4. Kafka | PASS | 15, 116 and 142 checked |
| 5. Back-pressure | PASS | 142 |
| 6. Restart | PASS | 157 |

## 1. End-to-end test

- **Did:** sent the saved 20-record response through the whole pipeline.
- **Expected:** 15 kept (7 `add-book`, 8 `edit-book`) and 5 dropped.
- **Got:** NiFi kept 15 and dropped 5, Kafka held 15, Spark counted 15 with the
  same split. The percentages in each window add up to 100.
- **Proof:** [canvas](screenshots/01-full-canvas.png),
  [counters](screenshots/05-end-to-end-counters.png),
  [Spark output, batch 0](logs/spark-complete-before-restart.txt)

## 2. Filter test

- **Did:** sent `filter_test.json`: one `edit-book`, one `add-book`, one
  `add-cover` and one record with no kind.
- **Expected:** 2 kept, 2 dropped.
- **Got:** 2 kept, 2 dropped, 2 new Kafka messages.
- **Also checked:** sending the same 20 records again gave 20 duplicates and no
  new Kafka messages.
- **Proof:** [filter log](logs/filter-test.txt),
  [duplicate log](logs/duplicate-check.txt),
  [canvas](screenshots/04-filter-test-canvas.png),
  [rules](screenshots/07-config-routeonattribute.png)

## 3. Source test

- **Did:** started `InvokeHTTP` with `SplitJson` stopped, so the response stayed
  in the queue. Then let it poll once more.
- **Expected:** data in the first queue, and provenance events for each poll.
- **Got:** 1 FlowFile in the queue, and 2 `RECEIVE` events 60 seconds apart.
- **Proof:** [queue](screenshots/03-source-test-queue.png),
  [provenance](screenshots/03-source-test-provenance.png),
  [log](logs/source-test.txt)

## 4. Kafka test

- **Did:** compared what NiFi sent with what the topic holds.
- **Expected:** the same number, one JSON record per message, only three fields.
- **Got:** the `Messages Sent` counter matched the topic offset each time: 15,
  116 and 142. The console consumer printed 15 records with only `id`, `kind`
  and `timestamp`.
- **Proof:** [topic command and consumer output](logs/kafka-consumer-20-records.txt),
  [publisher settings](screenshots/07-config-publishkafka.png). Earlier
  screenshots from Codespaces are in [`Kafka_evidence/`](Kafka_evidence/).

## 5. Back-pressure test

- **Did:** limited every queue to 5, stopped `PublishKafka`, then ran one live
  poll of 100 records.
- **Expected:** queues fill from the publisher backwards, and processors with a
  full queue after them stop working.
- **Got:** seven queues reached their limit and turned red. Nothing was lost: after
  `PublishKafka` started again, every queue emptied and 26 messages reached Kafka.
- **Why one queue shows 58:** the limit is checked before a processor runs, not
  while it runs. `SplitJson` turns one file into 100 in a single run, so it goes
  over the limit once and then has to wait.
- **Proof:** [full](screenshots/06-back-pressure-full.png),
  [drained](screenshots/06-back-pressure-drained.png),
  [log](logs/back-pressure-test.txt)

## 6. Restart test

- **Did:** stopped Spark, restarted NiFi, sent the same 20 records again, then
  started Spark with the same checkpoint folder.
- **Got (NiFi):** the processors that had been running came back by themselves.
  The 15 kept records were published a second time (142 to 157).
- **Got (Spark):** it continued from batch 5 instead of batch 0. Its total went
  from 142 to 157, so it read the 15 new messages and no old ones.
- **Why there are duplicates:** `DetectDuplicate` keeps its ids in memory, so a
  NiFi restart forgets them. To Kafka and Spark the 15 records are new messages.
  The checkpoint stops Spark from re-reading messages; it can't tell that two
  different messages describe the same change.
- **Proof:** [NiFi log](logs/restart-test.txt),
  [NiFi after restart](screenshots/09-restart-nifi-resumed.png),
  [Spark before](logs/spark-complete-before-restart.txt),
  [Spark after](logs/spark-complete-after-restart.txt)

## Other evidence

- Controller services: [screenshot](screenshots/08-controller-services.png)
- Spark in `append` mode, each closed window printed once:
  [log](logs/spark-append.txt)
- Spark on JDK 21: the tests that need no Kafka pass, and a message sent by hand
  from Kafka UI to a separate test topic was counted. The six tests above were not
  repeated on JDK 21.
- Spark tests that need no Kafka: [output](../spark/tests/offline-test-output.txt)
- Flow that saves a fallback file: [screenshot](screenshots/02-save-fallback-group.png)
