# BikeCast

Forecasting Vélib' bike and dock availability along a route in Paris, together with the chance of rain.
Data Streaming Project, M2 IASO 2026–2027.

> Work in progress: the current version is the baseline ingestion pipeline (Vélib' → Kafka → Spark).

## Architecture (current)

```
Vélib' GBFS feed ──(every 10 s)──> velib-producer ──> Kafka topic ──> Spark Structured Streaming
station_status.json                 (Python)          velib.station_status   (standalone cluster:
                                                      3 partitions,           master + worker + driver)
                                                      key = station_id
```

| Service | Role |
|---|---|
| `kafka` | Single Kafka 4.0 broker in KRaft mode (no ZooKeeper). |
| `kafka-init` | Creates the `velib.station_status` topic, then exits. |
| `velib-producer` | Fetches the whole station status feed every 10 s and publishes one message per station (raw record + `fetched_at`, `feed_last_updated`). |
| `spark-master`, `spark-worker` | Spark 4.0.1 standalone cluster. |
| `spark-driver` | Submits `spark/jobs/stream_station_status.py` to the cluster: reads Kafka, parses the JSON and prints a summary of each micro-batch. |

## Running it

Requirements: Docker with Docker Compose, and about 4 GB of memory available to Docker.

```bash
docker compose up -d --build
```

Check that it works:

```bash
docker compose logs -f velib-producer   # "Published 1525 station records" every 10 s
docker compose logs -f spark-driver     # one summary table per micro-batch
```

- Spark master UI: http://localhost:8080
- Spark driver / Structured Streaming UI: http://localhost:4040
- Kafka from your laptop: `localhost:29092`

Read raw messages from the topic:

```bash
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:9092 --topic velib.station_status --max-messages 3
```

Add a second Spark worker: `docker compose up -d --scale spark-worker=2`

Stop everything (`-v` also deletes Kafka data and the cached jars):

```bash
docker compose down        # or: docker compose down -v
```

The first start of `spark-driver` downloads the Kafka connector jars, which takes about a minute. They are then cached in the `ivy-cache` volume.

## Notes on the data

- **The feed refreshes about once a minute.** With a 10 s poll, each snapshot is published about 6 times. Duplicates are removed in Spark (on `station_id` + `feed_last_updated`), not in the producer.
- **Don't use `last_reported` as event time.** For every station it lags real time by 50+ minutes, and some stations report dates years ago (probably closed stations). `feed_last_updated` (the feed's `lastUpdatedOther`) is up to date and is the better event-time column.
