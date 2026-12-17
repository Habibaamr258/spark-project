# Open Library Edits: NiFi stage

This project polls Open Library once per minute, removes recently seen change IDs,
keeps selected kinds, and publishes one small JSON object per Kafka message. The
message contains only `id`, `kind`, and `timestamp`; person and network fields are
not copied into the output.

## Architecture

```text
Open Library JSON --InvokeHTTP--> SplitJson --> EvaluateJsonPath --> DetectDuplicate
                                                               --> RouteOnAttribute
                                                               --> AttributesToJSON
                                                               --> PublishKafka_2_6 --> Kafka

Fallback GetFile (disabled) -----------^
```

Kafka has two addresses: NiFi uses `kafka:29092` inside Compose; programs on the
host use `localhost:9092`.

## Start the stack

1. Copy `.env.example` to `.env`. Put your contact email in `CONTACT_EMAIL` and
   choose a private NiFi password at least 12 characters long in `NIFI_PASSWORD`.
2. Run the commands in [commands.md](commands.md), in order.
3. Open `https://localhost:8443/nifi`. Accept the local self-signed certificate
   warning and sign in with the values from `.env`.
4. Open the deployed flow in the NiFi UI to inspect and demonstrate it. The
   verified flow was initially configured through NiFi's REST API; its exported
   definition is [openlibrary-flow.json](nifi-conf-export/openlibrary-flow.json).

On Windows, Docker Desktop passes the folder permissions through the bind mounts.
On Linux, if NiFi cannot write to the output/export mounts, give the folders to
the NiFi container user (UID 1000): `sudo chown -R 1000:1000 nifi-data nifi-conf-export`.
The named `nifi-conf-data` volume preserves NiFi's flow configuration across
container recreation. The health check uses NiFi's container hostname because
this image binds HTTPS to that address instead of loopback.

## Processors and why they are used

| Group | Processor | Purpose |
|---|---|---|
| Source | InvokeHTTP - Poll Open Library | Requests `https://openlibrary.org/recentchanges.json?limit=100` every 60 seconds with a descriptive User-Agent. |
| Filter | SplitJson - One change per FlowFile | The response is a top-level JSON array, so `$[*]` splits each change into one FlowFile. |
| Filter | EvaluateJsonPath - Safe fields only | Reads `id`, `kind`, and `timestamp` into FlowFile attributes. It does not select author or IP fields. |
| Filter | DetectDuplicate - Recent ID check | Uses the shared DistributedMapCache client/server and `id` as the key. IDs expire after one hour. |
| Filter | RouteOnAttribute - Select change kinds | Keeps `edit-book` and `add-book`. A separate `missing-kind` rule drops records whose kind is absent or blank; this prevents malformed events from passing as valid data. Other kinds go to `unmatched`. |
| Filter | AttributesToJSON - Build safe message | Writes exactly the `id`, `kind`, and `timestamp` attributes as the entire FlowFile content. |
| Publish | PublishKafka_2_6 - Send to Kafka | Sends one JSON FlowFile as one message to `openlibrary-changes`; its failure relationship goes to a Funnel rather than being left dangling. |
| Fallback | GetFile - Read 20-record fallback | Reads the sanitized sample from the mounted fallback folder. The fallback group is stopped by default and joins at SplitJson. |

The sanitized live sample contained `edit-book`, `add-book`, `add-cover`,
`merge-works`, and `new-account`. We chose `edit-book` and `add-book` because
they describe book edits and additions; cover, work-merge, and account changes
are outside this stream's initial scope. The separate `missing-kind` rule is my
additional safeguard: it drops malformed records instead of treating a missing
kind as a valid change. The `unmatched` and `missing-kind` relationships are
counted and discarded.

## Controller services

Enable the `DistributedMapCacheServer` service on port `4557` and the
`DistributedMapCacheClientService` that connects to `localhost:4557`. Select the
client in DetectDuplicate and set its Age Off Duration to `1 hour`. On a single
NiFi container, `localhost` is the same container as the server. Cache contents
are in memory, so a NiFi restart can temporarily allow a previously seen ID
through again.

## Counting records

Record queue counts at these points in the UI:

| Point | Meaning |
|---|---|
| After SplitJson | Records received from the source |
| Duplicate relationship | Already-seen IDs dropped |
| `unmatched` + `missing-kind` | Non-selected or malformed records dropped |
| Before PublishKafka | Selected, non-duplicate records kept |
| Kafka consumer | Messages actually published |

Take a screenshot before and after each test; queues can drain quickly. Data
Provenance on InvokeHTTP and SplitJson shows that records entered the flow.
Do not open or screenshot raw source attributes: the source response can include
person/network fields. The Kafka output and the supplied fallback fixtures only
contain the approved three fields.

## Fallback input

The fallback process group uses GetFile against
`/opt/nifi/nifi-current/fallback`. It is disabled by default; enabling it sends
the file into the same SplitJson/filter/publish path as the live source. The
sanitized fixtures in `nifi-data/fallback/` contain only `id`, `kind`, and
`timestamp`; one has 20 records for repeatable test counts.

## Evidence and screenshots

Test notes are in [evidence/test-results.md](evidence/test-results.md). Use
[evidence/screenshot-checklist.md](evidence/screenshot-checklist.md) to capture
your own UI screenshots. I cannot capture screenshots from your local NiFi UI;
the saved evidence files contain API/CLI counts, not screenshots.

## Problems solved and environment note

- The first health check used loopback, but NiFi listens on its container
  address. The Compose health check now uses the container IP, and the named
  configuration volume preserves the flow between container restarts.
- NiFi does not allow connection changes while a destination processor is
  running. For the back-pressure test, the flow was stopped before temporary
  queue thresholds were applied, then the original thresholds were restored.
- The duplicate cache is in memory. Restarting NiFi can clear it, so a seen ID
  may pass again after restart.
- The pinned `apache/nifi:1.28.1` image reports Java 11 in its container, not
  JDK 21. I left the image/runtime unchanged; this project still needs a
  course-approved JDK 21 runtime to satisfy that environment requirement.

## Re-import

In the NiFi UI, use **Upload template** only if the export is a legacy template.
For this flow definition, use the process-group menu's **Upload flow definition**
and select `nifi-conf-export/openlibrary-flow.json`, then instantiate it in the
root canvas. Depending on the exact UI context, the equivalent REST API is
`POST /nifi-api/process-groups/{parentGroupId}/process-groups`.

## Viva questions

1. **Why do we split the JSON?** The endpoint returns an array; Kafka needs one
   change in each message.
2. **How often does the source poll?** Every 60 seconds.
3. **Why use DetectDuplicate?** It prevents repeated IDs from being sent again
   during the one-hour cache period.
4. **What is the duplicate key?** The change's `id`.
5. **Why keep only two kinds?** They represent book additions and edits, which
   are the chosen scope of this stream.
6. **How do we avoid sending personal data?** We select only three attributes
   and replace the message body with those attributes before Kafka.
7. **What is the Kafka topic?** `openlibrary-changes`.
8. **Why are there two Kafka listeners?** NiFi needs a Docker-network address;
   host tools and the teammate's Spark need `localhost:9092`.
9. **Why may a duplicate pass after restart?** The cache service is in memory
   and may not retain its entries when NiFi restarts.
10. **What does back pressure do?** It pauses upstream work when a queue reaches
    its configured limit, preventing unbounded queue growth.

