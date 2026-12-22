"""Stream MBTA V3 API server-sent events into Redpanda.

Usage:
    uv run python producer/mbta_producer.py vehicles
"""
import argparse
import json
import logging
import os
import random
import signal
import time
from datetime import datetime, timezone

import requests
from confluent_kafka import KafkaException, Producer
from dotenv import load_dotenv

load_dotenv()

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("mbta_producer")

STREAMS = {
    "vehicles": {
        "url": "https://api-v3.mbta.com/vehicles",
        "params": {"filter[route_type]": "3"},
        "topic": "vehicles.raw",
    },
    "predictions": {
        "url": "https://api-v3.mbta.com/predictions",
        "params": {"filter[route_type]": "3"},
        "topic": "predictions.raw",
    },
}

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
READ_TIMEOUT_S = 60
MAX_BACKOFF_S = 60
STATS_EVERY_S = 30
FATAL_STATUS = {400, 401, 403, 404}


class FatalError(Exception):
    """An error that retrying cannot fix, such as a bad API key."""


class MbtaProducer:
    def __init__(self, stream_name):
        cfg = STREAMS[stream_name]
        self.stream_name = stream_name
        self.url = cfg["url"]
        self.params = cfg["params"]
        self.topic = cfg["topic"]
        self.headers = {
            "x-api-key": os.getenv("MBTA_API_KEY"),
            "Accept": "text/event-stream",
        }
        self.running = True
        self.stats = {"received": 0, "delivered": 0, "failed": 0, "malformed": 0, "reconnects": 0}
        self.last_stats = time.monotonic()
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP_SERVERS,
            "client.id": f"mbta-{stream_name}-producer",
            "acks": "all",
            "enable.idempotence": True,
            "compression.type": "zstd",
            "linger.ms": 50,
            "partitioner": "murmur2_random",
        })

    def stop(self, signum, frame):
        log.info("Received signal %s, shutting down...", signum)
        self.running = False

    def on_delivery(self, err, msg):
        if err is not None:
            self.stats["failed"] += 1
            log.error("Delivery failed for key %s: %s", msg.key(), err)
        else:
            self.stats["delivered"] += 1

    def publish(self, event_type, record, received_at):
        envelope = {
            "event": event_type,
            "received_at": received_at,
            "source": self.stream_name,
            "data": record,
        }
        key = record.get("id", "")
        while True:
            try:
                self.producer.produce(
                    self.topic,
                    key=key.encode("utf-8"),
                    value=json.dumps(envelope).encode("utf-8"),
                    on_delivery=self.on_delivery,
                )
                break
            except BufferError:
                self.producer.poll(1)  # local queue full: wait for deliveries to drain
        self.producer.poll(0)
        self.stats["received"] += 1

    def handle_event(self, event_type, data_text):
        received_at = datetime.now(timezone.utc).isoformat()
        try:
            data = json.loads(data_text)
        except ValueError:
            self.stats["malformed"] += 1
            log.warning("Skipping malformed %s event: %.200s", event_type, data_text)
            return
        records = data if event_type == "reset" else [data]
        for record in records:
            self.publish(event_type, record, received_at)

    def maybe_log_stats(self):
        now = time.monotonic()
        if now - self.last_stats >= STATS_EVERY_S:
            log.info("stats %s queued=%d", self.stats, len(self.producer))
            self.last_stats = now

    def stream_once(self):
        with requests.get(
            self.url,
            params=self.params,
            headers=self.headers,
            stream=True,
            timeout=(10, READ_TIMEOUT_S),
        ) as response:
            if response.status_code in FATAL_STATUS:
                raise FatalError(f"HTTP {response.status_code}: {response.text[:300]}")
            response.raise_for_status()
            log.info("Connected to %s (HTTP %s)", self.url, response.status_code)

            event_type = None
            for line in response.iter_lines(decode_unicode=True):
                if not self.running:
                    return
                self.maybe_log_stats()
                if not line or line.startswith(":"):
                    continue
                field, _, value = line.partition(":")
                value = value.lstrip()
                if field == "event":
                    event_type = value
                elif field == "data":
                    self.handle_event(event_type, value)

    def run(self):
        signal.signal(signal.SIGINT, self.stop)
        signal.signal(signal.SIGTERM, self.stop)
        backoff = 1
        while self.running:
            try:
                self.stream_once()
                backoff = 1
                if self.running:
                    log.warning("Stream ended by server; reconnecting in 1s")
                    self.stats["reconnects"] += 1
                    time.sleep(1)
            except FatalError as exc:
                log.error("Fatal error, not retrying: %s", exc)
                break
            except (requests.RequestException, KafkaException) as exc:
                self.stats["reconnects"] += 1
                sleep_s = backoff + random.uniform(0, 1)
                log.warning("Stream error: %r; reconnecting in %.1fs", exc, sleep_s)
                time.sleep(sleep_s)
                backoff = min(backoff * 2, MAX_BACKOFF_S)

        log.info("Flushing pending messages...")
        undelivered = self.producer.flush(30)
        log.info("Done. stats=%s undelivered=%d", self.stats, undelivered)


def main():
    parser = argparse.ArgumentParser(description="Stream MBTA events into Redpanda")
    parser.add_argument("stream", choices=STREAMS.keys())
    args = parser.parse_args()
    MbtaProducer(args.stream).run()


if __name__ == "__main__":
    main()