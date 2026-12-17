# Test results

These results were recorded from the running Compose stack and NiFi REST/Kafka
counts. Screenshots were not captured in this environment; use
[`screenshot-checklist.md`](screenshot-checklist.md) to capture the listed UI
screens locally.

| Test | What I did | Expected result | Actual result | Screenshot proof |
|---|---|---|---|---|
| Source | Start InvokeHTTP and inspect its outgoing queue and provenance. | The endpoint returns 100 records per response and NiFi records the fetch. | **PASS.** HTTP 200; two source FlowFiles produced 200 SplitJson records; provenance query found eight InvokeHTTP RECEIVE events. | Not captured here; capture `01-source.png`. |
| Filter | Process a four-record sample with selected, unrelated, and missing-kind records. | Two selected continue; one unmatched and one missing-kind are dropped. | **PASS.** Two selected marker messages appeared in Kafka; neither dropped marker appeared; zero duplicates. | Not captured here; capture `02-filter.png`. |
| Kafka | Consume the topic and compare its change in message count with PublishKafka input. | One JSON object per message with only `id`, `kind`, and `timestamp`. | **PASS.** Topic count changed from 733 to 748 (+15), matching PublishKafka's +15 input count. All 748 consumed messages had exactly the three approved fields. | Not captured here; capture `03-kafka.png`. |
| End-to-end | Enable fallback and process the sanitized 20-record fixture. | Kept + unmatched + missing-kind + duplicates equals 20. | **PASS.** 20 input; 15 kept/published, five unmatched, zero duplicates. | Not captured here; capture `04-fallback-20.png`. |
| Restart | Run `docker compose restart nifi`, then inspect the flow and processor counts. | Flow resumes; an in-memory cache reset can allow previously seen IDs again. | **PASS.** InvokeHTTP returned to RUNNING; SplitJson processed 100 records and RouteOnAttribute passed 91. No duplicate repeat was asserted. Count-only details: [`restart-result.txt`](restart-result.txt). | Not captured here; capture `05-restart.png`. |
| Back pressure | Restart NiFi to clear its in-memory cache, stop PublishKafka, temporarily set live-path queues to five, then start InvokeHTTP. | Publish queue reaches five and full queues back-pressure upstream; restarting PublishKafka drains the queues. | **PASS.** Publish queue reached 5/5. Four intermediate queues reached or exceeded 5; the largest observed queue was 78 against threshold 5. PublishKafka was restarted, queues drained, other thresholds were restored to 10000, the publish queue remained at 5, and InvokeHTTP returned to 60 sec. See [`backpressure-result.txt`](backpressure-result.txt). | Not captured here; capture `06-backpressure.png` and the post-restart view. |

