# Open Library Real-Time Data Pipeline

A real-time data pipeline that collects recent changes from the **Open Library API**, filters and publishes events through **Apache NiFi** and **Apache Kafka**, then processes the stream using **Spark Structured Streaming**.

## Architecture

![Architecture diagram](docs/architecture.png)

## Technologies

- **Apache NiFi 1.28.1** – Data ingestion and filtering.
- **Apache Kafka 4.1.1** – Real-time message streaming.
- **Apache Spark Structured Streaming** – Stream processing and aggregation.
- **Kafka UI (kafbat) 1.5.1** – Web page to browse the topic and send test messages.
- **Docker & Docker Compose** – Environment setup and service management.
- **Java JDK 21** – Project runtime requirement.

## Key Features

- Collects recent changes from the Open Library API.
- Filters events to keep `add-book` and `edit-book`.
- Detects duplicate events using their IDs.
- Publishes one JSON message per event to Kafka.
- Processes incoming events and calculates change counts and percentages over time windows.
- Excludes personal and network-related fields from published messages.

## Kafka Configuration

| Setting | Value |
|---|---|
| Topic | `openlibrary-changes` |
| Partitions | 1 |
| Replication Factor | 1 |
| Host Bootstrap Server | `localhost:9092` |
| Docker Bootstrap Server | `kafka:29092` |

Each published message contains:

```json
{
  "id": "...",
  "kind": "add-book",
  "timestamp": "..."
}
```

## Getting Started

1. Copy `.env.example` to `.env`. Set a NiFi password and your contact email.
2. `docker volume create openlibrary-nifi-conf-data`
3. `docker compose up -d --build --wait`
4. Create the topic (command in the setup guide, section 2.5).
5. `python setup_flow.py`, then `python setup_flow.py start`. This sends the 20-record fallback file.
6. Run the Spark job ([Spark README](spark/README.md)).
7. For live data, start `InvokeHTTP - Poll Open Library` in the NiFi UI.
8. To send your own messages, open Kafka UI at `http://localhost:8080` ([how](commands.md)).

Full instructions: **[Setup Guide](setup%20guide.md)**.

## Documents

| Document | Contents |
|---|---|
| [Setup guide](setup%20guide.md) | Installation, running, clean tests, common issues |
| [Filter rules](docs/filter-rules.md) | Change kinds, our rules and reasons, kept and dropped counts |
| [Test results](evidence/test-results.md) | All six tests with screenshots and logs |
| [Spark job](spark/README.md) | `spark-submit` command and design choices |

## Repository Structure

```text
spark-project/
├── docs/                 architecture diagram, filter rules
├── evidence/             test results, screenshots, logs
├── nifi/                 Dockerfile: NiFi 1.28.1 on JDK 21
├── nifi-conf-export/     exported NiFi flow
├── nifi-data/fallback/   saved API responses
├── spark/                Spark job and its tests
├── docker-compose.yml
├── setup_flow.py         loads and starts the flow
├── commands.md
└── setup guide.md
```

## Team Project

Developed as part of the **Real-Time Data Pipeline** course project.

The project demonstrates real-time data ingestion, filtering, message streaming, and distributed stream processing.