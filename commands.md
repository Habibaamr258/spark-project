# Commands (run from this project folder)

In a PowerShell terminal:

```powershell
Copy-Item .env.example .env
# Edit .env: set CONTACT_EMAIL and NIFI_PASSWORD (at least 12 characters).

docker volume create openlibrary-nifi-conf-data
docker compose up -d --build --wait
docker compose ps
docker compose logs --tail 100 kafka nifi
```

To save a new fallback response, open the NiFi group **Save fallback -
InvokeHTTP to PutFile**, start its four processors, and stop them after a few
seconds. The file appears in `nifi-data/output/` with only `id`, `kind` and
`timestamp`; author and IP are removed before it is written. Copy it to
`nifi-data/fallback/` to use it.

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

Back-pressure test, in the NiFi UI:

1. Stop all processors. NiFi won't change a queue while the processor after it runs.
2. Set the back-pressure object threshold of each queue to 5.
3. Start everything except `PublishKafka_2_6` and `InvokeHTTP`.
4. Start `InvokeHTTP` for one poll, then stop it. The full queues turn red.
5. Start `PublishKafka_2_6`. The queues empty.
6. Stop all processors and set the thresholds back to 10000.

For a clean stop after collecting the evidence:

```powershell
docker compose down
```

To see live broker/container logs:

```powershell
docker compose logs -f kafka nifi
```

