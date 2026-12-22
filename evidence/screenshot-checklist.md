# Screenshot checklist

Capture screenshots yourself in the NiFi browser; this environment cannot take
screenshots of your local UI.

- [ ] Full canvas showing Source, Filter, Publish, and disabled Fallback groups.
- [ ] InvokeHTTP settings showing the URL, 60-second schedule, and User-Agent.
- [ ] SplitJson and EvaluateJsonPath settings showing `$[*]` and the three fields.
- [ ] Both DistributedMapCache services enabled and DetectDuplicate properties.
- [ ] RouteOnAttribute rules and the `unmatched`/`missing-kind` routes.
- [ ] PublishKafka_2_6 properties and its failure route.
- [ ] Source test: incoming queue count plus the Data Provenance event details.
- [ ] Filter test: sample queue counts for selected and discarded kinds.
- [ ] Kafka test: consumer output and the corresponding published-record count.
- [ ] End-to-end test: 20-record fallback run and the kept/dropped/duplicate counts.
- [ ] Restart test: running flow after restart and the resulting count.
- [ ] Back-pressure test: queue threshold set to 5, queue shown red, publisher stopped;
      then a second screenshot after restarting the publisher.
- [ ] Controller Services page showing both cache services enabled.

Avoid screenshots that expose raw source content or non-approved attributes.

