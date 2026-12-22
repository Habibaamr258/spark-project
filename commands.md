# Commands (run from this project folder)

In a PowerShell terminal:

```powershell
Copy-Item .env.example .env
# Edit .env: set CONTACT_EMAIL and NIFI_PASSWORD (at least 12 characters).

# Save a real response for fallback tests, but persist only the approved fields.
$ua = "StudentProject-NiFi/1.0 (contact: your-email@example.edu)"
$clean = @(& curl.exe -fsSL -A $ua "https://openlibrary.org/recentchanges.json?limit=100" |
  ConvertFrom-Json | Select-Object id, kind, timestamp)
$clean | ConvertTo-Json -Depth 3 | Set-Content nifi-data\fallback\recentchanges_live.json -Encoding utf8NoBOM
($clean | Select-Object -First 20) | ConvertTo-Json -Depth 3 |
  Set-Content nifi-data\fallback\recentchanges_20.json -Encoding utf8NoBOM

docker compose up -d
docker compose ps
docker compose logs --tail 100 kafka nifi
```

The raw response is processed in memory and is not written to disk or printed.
Only `id`, `kind`, and `timestamp` are saved in the fixtures. Replace the
example contact address in `$ua` with your own contact address before running
the command.

Wait until Kafka and NiFi report `healthy`. Open `https://localhost:8443/nifi`
and sign in using `.env`. Accept the self-signed certificate warning.

Create the topic (one partition and one replica):

```powershell
docker exec openlibrary-kafka /opt/kafka/bin/kafka-topics.sh --create --topic openlibrary-changes --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

Start a consumer on the host. It prints each message on its own line:

```powershell
docker exec openlibrary-kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic openlibrary-changes --from-beginning
```

To restart NiFi for the restart test:

```powershell
docker compose restart nifi
docker compose ps
docker compose logs --tail 100 nifi
```

To stop Kafka publishing during the back-pressure test, stop the processor in
the NiFi UI. Set the queue immediately before PublishKafka to 5 objects; to
show the effect propagating upstream, temporarily set the other live-path
queues to 5 as well. Start InvokeHTTP, capture the full queues, then restart
PublishKafka and restore all other thresholds to 10000. Keep the
pre-PublishKafka threshold at 5.

For a clean stop after collecting the evidence:

```powershell
docker compose down
```

To see live broker/container logs:

```powershell
docker compose logs -f kafka nifi
```

