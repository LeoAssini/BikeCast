"""Poll the Vélib' Métropole GBFS station_status feed and publish it to Kafka.

Every POLL_INTERVAL_SECONDS the whole feed (~1,500 stations) is fetched and each
station record is published as one Kafka message:

  key   = station_id (keeps each station's records ordered within one partition)
  value = the raw station record from the feed, plus two fields added here:
            fetched_at         epoch seconds when this poll was made
            feed_last_updated  epoch seconds the feed says it was last refreshed

The producer stays deliberately "dumb": no filtering, deduplication or type
fixing. Validation and cleaning happen in Spark.
"""

import json
import logging
import os
import signal
import threading
import time

import requests
from confluent_kafka import Producer

FEED_URL = os.getenv(
    "VELIB_STATUS_URL",
    "https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/station_status.json",
)
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "velib.station_status")
POLL_INTERVAL_SECONDS = float(os.getenv("POLL_INTERVAL_SECONDS", "10"))
HTTP_TIMEOUT_SECONDS = float(os.getenv("HTTP_TIMEOUT_SECONDS", "8"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("velib-producer")

stop = threading.Event()
signal.signal(signal.SIGTERM, lambda *_: stop.set())
signal.signal(signal.SIGINT, lambda *_: stop.set())

delivery_errors = 0


def on_delivery(err, _msg):
    global delivery_errors
    if err is not None:
        delivery_errors += 1


def fetch_feed(session: requests.Session) -> dict:
    resp = session.get(FEED_URL, timeout=HTTP_TIMEOUT_SECONDS)
    resp.raise_for_status()
    return resp.json()


def publish(producer: Producer, feed: dict, fetched_at: int) -> int:
    stations = feed.get("data", {}).get("stations", [])
    feed_last_updated = feed.get("lastUpdatedOther")
    for station in stations:
        record = dict(station, fetched_at=fetched_at, feed_last_updated=feed_last_updated)
        key = str(station.get("station_id", ""))
        while True:
            try:
                producer.produce(
                    TOPIC,
                    key=key.encode(),
                    value=json.dumps(record, separators=(",", ":")).encode(),
                    on_delivery=on_delivery,
                )
                break
            except BufferError:
                # Local queue full: let librdkafka send some messages, then retry.
                producer.poll(0.5)
        producer.poll(0)
    producer.flush(timeout=POLL_INTERVAL_SECONDS)
    return len(stations)


def main() -> None:
    producer = Producer(
        {
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": "velib-producer",
            "linger.ms": 50,
            "compression.type": "lz4",
        }
    )
    session = requests.Session()
    session.headers["User-Agent"] = "bikecast-student-project"
    log.info("Polling %s every %.0fs -> topic %s on %s",
             FEED_URL, POLL_INTERVAL_SECONDS, TOPIC, BOOTSTRAP_SERVERS)

    while not stop.is_set():
        started = time.monotonic()
        fetched_at = int(time.time())
        try:
            feed = fetch_feed(session)
            n = publish(producer, feed, fetched_at)
            log.info("Published %d station records (feed updated %s, delivery errors so far: %d)",
                     n, feed.get("lastUpdatedOther"), delivery_errors)
        except (requests.RequestException, ValueError) as exc:
            # Network error, HTTP error or invalid JSON: skip this poll, try again next time.
            log.warning("Poll failed: %s", exc)
        stop.wait(max(0.0, POLL_INTERVAL_SECONDS - (time.monotonic() - started)))

    log.info("Shutting down, flushing remaining messages")
    producer.flush(timeout=10)


if __name__ == "__main__":
    main()
