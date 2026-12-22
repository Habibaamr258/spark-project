# Project 24 – Open Library Edits
## Setup, Execution & Handoff Guide

This guide describes how to set up, run, test, and verify the complete data pipeline using Docker, Apache NiFi, Apache Kafka, and Spark Structured Streaming.

## Pipeline Architecture

```text
Open Library Recent Changes API
              |
              v
         Apache NiFi
       Ingestion + Filter
              |
              v
     Kafka: openlibrary-changes
              |
              v
   Spark Structured Streaming
              |
              v
            Console
```

---

# 1. Software & Versions

| Component | Version / Configuration | Notes |
|---|---|---|
| Apache NiFi | 1.28.1 | Runs in Docker, on JDK 21 (see `nifi/Dockerfile`) |
| Apache Kafka | 4.1.1 | Single broker, KRaft mode, runs in Docker |
| Docker Desktop / Compose | Recent version | Windows requires WSL2 and hardware virtualization |
| Kafka UI (kafbat) | 1.5.1 | Runs in Docker, `http://localhost:8080`, this computer only |
| Java | JDK 21 | Required by the project; Spark needs a compatible local Java runtime |
| Apache Spark | 3.5.9 (Scala 2.12) | Tested in WSL2. 4.0.5 (Scala 2.13) also works |
| Spark Kafka Connector | Matching package | Must match the Spark and Scala versions |

Kafka connector for Spark 3.5.9 (change it to match the installed Spark and Scala versions):

```text
org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9
```

NiFi and Kafka use Java inside their Docker containers. The local JDK is mainly needed for Spark if Spark runs on the host machine.

---

# 2. First-Time Setup

## 2.1 Get the project

Clone the repository and open the project folder:

```bash
git clone <repository-url>
cd <project-folder>
```

## 2.2 Configure environment variables

Create `.env` from `.env.example`.

**Linux / macOS / Git Bash:**

```bash
cp .env.example .env
```

**Windows PowerShell:**

```powershell
Copy-Item .env.example .env
```

Edit `.env` and set:

```text
NIFI_PASSWORD=<your-password-at-least-12-characters>
CONTACT_EMAIL=<your-contact-email>
```

- Use a NiFi password with at least 12 characters.
- Set a real contact email. Docker passes it to NiFi, and `InvokeHTTP` sends it in the User-Agent. After changing it, run `docker compose up -d` again.
- Never commit or upload `.env` to GitHub.
- Commit `.env.example` only; it must not contain real credentials.

## 2.3 Create the NiFi configuration volume

Run once:

```bash
docker volume create openlibrary-nifi-conf-data
```

## 2.4 Start NiFi and Kafka

```bash
docker compose up -d --build --wait
```

The first run builds the NiFi image with JDK 21.

Check container status:

```bash
docker compose ps
```

Wait until both NiFi and Kafka report `healthy`. NiFi may take approximately 3–5 minutes to become ready.

Useful Docker commands:

```bash
# View running containers
docker compose ps

# Follow all service logs
docker compose logs -f

# Follow NiFi logs
docker compose logs -f nifi

# Follow Kafka logs
docker compose logs -f kafka

# Stop services without removing containers
docker compose stop

# Start existing services
docker compose start

# Stop and remove containers (named volumes are not removed by this command)
docker compose down
```

## 2.5 Create the Kafka topic

Create the topic after Kafka is healthy:

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic openlibrary-changes \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

If the topic already exists, Kafka may report that it already exists. Check it with:

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic openlibrary-changes \
  --bootstrap-server localhost:9092
```

## 2.6 Open the NiFi UI

Open:

```text
https://localhost:8443/nifi
```

- Accept the browser certificate warning for the local development environment.
- Username: `student`
- Password: the value of `NIFI_PASSWORD` in `.env`.

For GitHub Codespaces:
- Open the **Ports** tab.
- Find port `8443`.
- Set the forwarded port protocol to HTTPS.
- Open the forwarded URL.

---

# 3. Load and Start the NiFi Flow

There are two supported ways to load the flow.

## Option A — NiFi UI

1. Open the NiFi UI.
2. Import the flow definition from:

   ```text
   nifi-conf-export/openlibrary-flow.json
   ```

3. Open the Process Group.
4. Open **Controller Services**.
5. Enable the `DistributedMapCacheServer` and then the `DistributedMapCacheClient`.
6. Confirm that the required processors and connections are valid.

## Option B — Setup Script

The script can upload the flow and enable the Controller Services.

It reads the NiFi login from `.env`.

```bash
python3 setup_flow.py
```

**Important:** Running `python3 setup_flow.py` without the `start` argument rebuilds the flow. It may remove and recreate the existing flow, so use it for initial setup only unless a rebuild is intended.

To start everything except the live source (this also sends the 20-record fallback file once):

```bash
python3 setup_flow.py start
```

For a fallback test, start the required fallback processors and Output Port, but keep the live `InvokeHTTP` source stopped.

Before running a test, verify the actual NiFi Canvas:
- The expected `PublishKafka` processor must exist and be connected to the kept-record path.
- Its Kafka bootstrap server must be `kafka:29092` when NiFi runs in the Docker network.
- The fallback `GetFile` must point to the intended test file.
- The fallback Output Port must be running.

---

# 4. Open Library Source & NiFi Ingestion

## Source API

| Item | Value |
|---|---|
| Source | Open Library Recent Changes API |
| Endpoint | `https://openlibrary.org/recentchanges.json?limit=100` |
| HTTP Method | `GET` |
| Polling Interval | 60 seconds |
| Maximum Records per Response | 100 |

## Main ingestion stages

1. **InvokeHTTP**
   - Sends GET requests to the Open Library Recent Changes API.
   - Polls the endpoint every 60 seconds.

2. **SplitJson**
   - Uses JSONPath `$[*]`.
   - Splits the API response array into individual change records.
   - Each resulting FlowFile represents one change record.

3. **EvaluateJsonPath**
   - Extracts `id`, `kind`, and `timestamp`.

4. **DetectDuplicate**
   - Uses `id` as the duplicate-detection key.
   - Uses DistributedMapCache.
   - Configured with a one-hour Age Off Duration.

5. **Filter and record shaping**
   - Keeps supported change types.
   - Shapes the outgoing record to the agreed three-field JSON structure.

6. **PublishKafka**
   - Publishes each kept record as one Kafka message to `openlibrary-changes`.

**Important:** `SplitJson` creates NiFi FlowFiles; it does not automatically save separate JSON files to disk. The Kafka producer publishes each FlowFile as a message when the flow is correctly connected.

---

# 5. Kafka Connection Details

| Connection location | Bootstrap server |
|---|---|
| From inside Docker (NiFi producer) | `kafka:29092` |
| From the host machine (consumer / Spark) | `localhost:9092` |
| From Spark inside the same Docker network | `kafka:29092` |

Kafka topic:

```text
openlibrary-changes
```

Topic configuration:

- Partitions: `1`
- Replication factor: `1`
- Kafka mode: KRaft
- Broker count: `1`

---

# 6. Kafka Message Format

Each Kafka message should contain one JSON object with exactly three fields:

```json
{
  "kind": "add-book",
  "id": "177420821",
  "timestamp": "2026-12-18T01:15:19.568752"
}
```

| Field | Type | Description |
|---|---|---|
| `kind` | String | Change type |
| `id` | String | Change identifier |
| `timestamp` | String | Event timestamp in ISO format, without timezone |

After filtering, the expected accepted types are:

- `add-book`
- `edit-book`

The following types are excluded:

- `new-account`
- `add-cover`
- Other unsupported change types

Do not include `author`, `IP`, or user-identifying fields in the published Kafka messages.

## PySpark JSON Schema

Use this schema to parse the Kafka message value:

```python
from pyspark.sql.types import StructType, StructField, StringType

schema = StructType([
    StructField("kind", StringType()),
    StructField("id", StringType()),
    StructField("timestamp", StringType())
])
```

**Timestamp handling:** The timestamp arrives as a String in ISO format without a timezone. Convert it to Spark Timestamp if it is required for Event Time processing.

**Connector compatibility:** Check the installed Spark and Scala versions before selecting the `spark-sql-kafka` connector package.

---

# 7. Fallback Test – Expected Results

Fallback file:

```text
nifi-data/fallback/recentchanges_20.json
```

Expected input:

| Record Type | Count |
|---|---:|
| `add-book` | 7 |
| `edit-book` | 8 |
| `new-account` | 4 |
| `add-cover` | 1 |
| **Total input** | **20** |

Expected result after filtering:

| Metric | Expected count |
|---|---:|
| Accepted / kept | 15 |
| Rejected / dropped | 5 |
| Published to Kafka | 15 |

For a clean topic with one partition and no earlier messages, the expected offset range is:

```text
0:15
```

This expected offset applies only to a clean test. Live polling and repeated runs increase the topic offsets.

## Important test rules

- Do not run `InvokeHTTP` during a test that expects exactly 15 records; it fetches live data every 60 seconds.
- The Kafka topic must start empty for the clean `0:15` test.
- The fallback is read when its NiFi Output Port is running.
- Each stop and start of `GetFile` sends the file once more.
- `DetectDuplicate` uses an in-memory cache. Restarting NiFi clears that cache.
- If the same fallback is processed again while its IDs remain in the one-hour cache, the second run may publish zero records.
- Do not keep a Kafka consumer running while deleting and recreating the topic.

---

# 8. Kafka Verification Commands

## 8.1 Check topic details

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh \
  --describe \
  --topic openlibrary-changes \
  --bootstrap-server localhost:9092
```

## 8.2 Check topic offsets

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server localhost:9092 \
  --topic openlibrary-changes
```

## 8.3 Read all messages from the beginning

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic openlibrary-changes \
  --from-beginning \
  --timeout-ms 8000
```

## 8.4 Count message types

Run in a Bash-compatible terminal with `grep`, `sort`, and `uniq` available:

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic openlibrary-changes \
  --from-beginning \
  --timeout-ms 8000 2>/dev/null \
  | grep -o '"kind":"[a-z-]*"' \
  | sort \
  | uniq -c
```

## 8.5 Check duplicate IDs

```bash
docker exec openlibrary-kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server localhost:9092 \
  --topic openlibrary-changes \
  --from-beginning \
  --timeout-ms 8000 2>/dev/null \
  | grep -o '"id":"[0-9]*"' \
  | sort \
  | uniq -d \
  | wc -l
```

Expected duplicate count for the clean 20-record test:

```text
0
```

---

# 9. How to Prepare a Clean Test

Kafka topics retain messages from earlier runs. For the project's single-broker Docker setup, the guide's clean-test procedure is to recreate the Kafka container. The Kafka service must not have a persistent data volume for this procedure to reset its topic data.

1. Stop NiFi:

   ```bash
   docker compose stop nifi
   ```

2. Remove the Kafka container:

   ```bash
   docker compose rm -sf kafka
   ```

3. Start Kafka again:

   ```bash
   docker compose up -d kafka
   ```

4. Wait until Kafka is healthy:

   ```bash
   docker compose ps
   ```

5. Recreate the topic:

   ```bash
   docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh \
     --create \
     --topic openlibrary-changes \
     --bootstrap-server localhost:9092 \
     --partitions 1 \
     --replication-factor 1
   ```

6. Start NiFi:

   ```bash
   docker compose start nifi
   ```

7. Wait until NiFi is healthy, then allow the fallback flow to process the input.

8. Check the topic offsets. For the clean 20-record test, the expected result is `0:15`.

**Do not run the live `InvokeHTTP` processor during this controlled fallback test.**

---

## Run Spark

From the project folder, in WSL2 or Linux:

```bash
SPARK_ENV_LOADED=1 JAVA_HOME=/usr/lib/jvm/java-21-openjdk-amd64 spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.9 \
  spark/openlibrary_stream.py --output-mode complete \
  --checkpoint file://$HOME/ol-checkpoint
```

`SPARK_ENV_LOADED=1` makes Spark skip `conf/spark-env.sh`, which may set another
Java version and override `JAVA_HOME`.

If you recreate Kafka, delete the checkpoint first (`rm -rf ~/ol-checkpoint`).
Options and design choices: [`spark/README.md`](spark/README.md).

---

# 10. Common Issues

| Problem | Possible solution |
|---|---|
| `docker compose up` reports a missing or invalid `NIFI_PASSWORD` | Confirm `.env` exists and the password is at least 12 characters |
| Docker reports `Virtual Machine Platform is not enabled` | Enable the required Windows features, check virtualization, and restart Windows |
| NiFi UI is unavailable immediately after startup | Wait for NiFi to become healthy; startup may take 3–5 minutes |
| NiFi repeatedly asks for login or reports communication errors | Use one browser tab and the same NiFi URL; keep the Codespace active if applicable |
| Codespaces reports `Invalid host header` | Check `NIFI_WEB_PROXY_HOST` in `docker-compose.yml` |
| Kafka offset is `0:0` | Check that the fallback Output Port is running and the flow is connected to `PublishKafka` |
| Kafka has more than 15 messages after the test | Live `InvokeHTTP` may have been running, or the fallback may have been processed more than once |
| The second fallback run publishes zero messages | The in-memory `DetectDuplicate` cache may still contain those IDs |
| Spark cannot connect to Kafka | Check whether Spark should use `localhost:9092` or `kafka:29092` based on where Spark runs |
| Spark stops with "offset was changed" | Kafka was recreated but the checkpoint is old. Delete the checkpoint folder |
| Spark prints nothing for the fallback file | Use `--output-mode complete`. In `append` mode a window is printed only after newer data closes it |
| NiFi refuses to change a queue threshold | Stop the processor after that queue first |
| Spark runs on the wrong Java version | `conf/spark-env.sh` overrides `JAVA_HOME`. Add `SPARK_ENV_LOADED=1` before the command |
| A message sent from Kafka UI is not counted | It must be valid JSON with `kind` and a UTC `timestamp`. In `append` mode, old timestamps are dropped as late |
| Spark cannot load the Kafka source | Check the Spark, Scala, and Kafka connector versions for compatibility |

---

# 11. Privacy & Security Requirements

- Do not extract, display, store, or publish `author`, `IP`, or usernames.
- The outgoing Kafka message should contain only `id`, `kind`, and `timestamp`.
- Do not capture screenshots of raw `InvokeHTTP` content or raw Data Provenance because they may contain personal data.
- Never upload `.env`, passwords, or access tokens to GitHub.
- Configure the API User-Agent with a contact email.
- Keep API polling at the configured 60-second interval.

---

# 12. Final Validation Checklist

## Environment

- [ ] Docker Desktop is running.
- [ ] NiFi container is healthy.
- [ ] Kafka container is healthy.
- [ ] Kafka topic `openlibrary-changes` exists.
- [ ] NiFi UI is accessible.

## NiFi

- [ ] The correct flow is loaded.
- [ ] Required Controller Services are enabled.
- [ ] The fallback input file path is correct.
- [ ] The kept-record path is connected to `PublishKafka`.
- [ ] `PublishKafka` uses `kafka:29092`.
- [ ] The fallback Output Port is running for fallback tests.
- [ ] `InvokeHTTP` is stopped during fixed-count tests.

## Kafka

- [ ] Topic has one partition and replication factor one.
- [ ] Kafka messages contain one JSON record each.
- [ ] Messages contain only `id`, `kind`, and `timestamp`.
- [ ] Only `add-book` and `edit-book` are published.
- [ ] Clean fallback test produces 15 messages.

## Spark

- [ ] Spark uses the correct broker address.
- [ ] Spark subscribes to `openlibrary-changes`.
- [ ] The Kafka connector matches Spark and Scala versions.
- [ ] JSON messages are parsed with the correct schema.
- [ ] `timestamp` is converted if Event Time processing is required.
- [ ] Streaming output is validated and saved as evidence.

## Evidence

- [ ] Full NiFi Canvas screenshot.
- [ ] InvokeHTTP and SplitJson configuration screenshots.
- [ ] EvaluateJsonPath and DetectDuplicate configuration screenshots.
- [ ] Route/filter configuration screenshot.
- [ ] PublishKafka configuration screenshot.
- [ ] Kafka consumer output screenshot.
- [ ] Clean fallback test evidence: 20 input, 15 kept/published, 5 dropped.
- [ ] Back-pressure screenshot before and after restarting PublishKafka.
- [ ] Spark Structured Streaming output screenshot.

Results: [`evidence/test-results.md`](evidence/test-results.md)

---

# 13. Important Final Verification

Before treating the pipeline as complete, verify the **actual running NiFi Canvas** and inspect a real Kafka message.

The exported flow definition, the running NiFi flow, and the documentation must agree on:

- The presence and connection of `PublishKafka`.
- The fallback `GetFile` input path.
- The final JSON fields and their data types.
- The Kafka topic and bootstrap server.
- The accepted change types.

The running flow and the actual Kafka message are the final source of truth for the Spark data contract.
