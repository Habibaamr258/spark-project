# Open Library Real-Time Data Pipeline

A real-time data pipeline that collects recent changes from the **Open Library API**, filters and publishes events through **Apache NiFi** and **Apache Kafka**, then processes the stream using **Spark Structured Streaming**.

## Architecture

```text
Open Library API
       |
       v
   Apache NiFi
 (Ingestion & Filtering)
       |
       v
 Apache Kafka
(openlibrary-changes)
       |
       v
Spark Structured Streaming
       |
       v
    Console Output
```

## Technologies

- **Apache NiFi 1.28.1** – Data ingestion and filtering.
- **Apache Kafka 4.1.1** – Real-time message streaming.
- **Apache Spark Structured Streaming** – Stream processing and aggregation.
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

1. Clone the repository.
2. No `.env` is needed: the NiFi login is fixed in `docker-compose.yml` and `setup_flow.py`.
3. Start the services using Docker Compose.
4. Configure and run the NiFi flow.
5. Run the Spark Structured Streaming application.

For detailed installation, configuration, commands, and testing instructions, see **[Setup Guide](setup%20guide.md)**.

For the Spark job, see the **[Spark guide](spark/README.md)** and the **[Spark test evidence](evidence/spark/README.md)**.

## Repository Structure

```text
spark-project/
├── evidence/
│   └── Kafka_evidence/
├── nifi-conf-export/
├── nifi-data/
├── docker-compose.yml
├── commands.md
├── setup guide.md
└── README.md
```

## Team Project

Developed as part of the **Real-Time Data Pipeline** course project.

The project demonstrates real-time data ingestion, filtering, message streaming, and distributed stream processing.