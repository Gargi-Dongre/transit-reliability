"""Replay bronze events from Iceberg (S3) into Redpanda.

Example:
    uv run python replay/replay_bronze.py --start 2026-12-23T14:00:00+00:00 --minutes 10 --speed 10
"""
import argparse
import os
import time
from datetime import datetime, timedelta

import boto3
from confluent_kafka import Producer
from dotenv import load_dotenv
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import And, EqualTo, GreaterThanOrEqual, LessThan

load_dotenv()

REGION = os.environ.get("AWS_REGION", "us-east-2")
DATABASE = os.environ["GLUE_DATABASE"]
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")


def load_events(topic, start, end):
    creds = boto3.Session().get_credentials().get_frozen_credentials()
    catalog = load_catalog("glue", **{
        "type": "glue",
        "glue.region": REGION,
        "s3.region": REGION,
        "s3.access-key-id": creds.access_key,
        "s3.secret-access-key": creds.secret_key,
    })
    tbl = catalog.load_table(f"{DATABASE}.bronze_events")
    arrow = tbl.scan(
        row_filter=And(
            EqualTo("topic", topic),
            GreaterThanOrEqual("kafka_timestamp", start.isoformat()),
            LessThan("kafka_timestamp", end.isoformat()),
        ),
        selected_fields=("message_key", "value", "kafka_timestamp", "kafka_partition", "kafka_offset"),
    ).to_arrow()
    return arrow.sort_by([("kafka_timestamp", "ascending"),
                          ("kafka_partition", "ascending"),
                          ("kafka_offset", "ascending")]).to_pylist()


def replay(events, target, speed):
    producer = Producer({
        "bootstrap.servers": BOOTSTRAP,
        "acks": "all",
        "enable.idempotence": True,
        "compression.type": "zstd",
        "linger.ms": 50,
        "partitioner": "murmur2_random",
    })
    if not events:
        print("No events in range.")
        return 0
    first_ts = events[0]["kafka_timestamp"]
    wall_start = time.monotonic()
    for i, e in enumerate(events, 1):
        if speed > 0:
            due = (e["kafka_timestamp"] - first_ts).total_seconds() / speed
            ahead = due - (time.monotonic() - wall_start)
            if ahead > 0:
                time.sleep(ahead)
        while True:
            try:
                producer.produce(target, key=(e["message_key"] or "").encode(),
                                 value=e["value"].encode())
                break
            except BufferError:
                producer.poll(1)
        producer.poll(0)
        if i % 10000 == 0:
            print(f"  {target}: {i:,}/{len(events):,}")
    remaining = producer.flush(30)
    return len(events) - remaining


def main():
    p = argparse.ArgumentParser(description="Replay bronze events into Redpanda")
    p.add_argument("--start", required=True, help="ISO timestamp with offset, e.g. 2026-12-23T14:00:00+00:00")
    p.add_argument("--minutes", type=int, default=10)
    p.add_argument("--speed", type=float, default=10.0, help="1 = original pace, 0 = as fast as possible")
    p.add_argument("--topics", nargs="+", default=["vehicles.raw", "predictions.raw"])
    p.add_argument("--target-suffix", default="replay", help="vehicles.raw -> vehicles.<suffix>")
    args = p.parse_args()

    start = datetime.fromisoformat(args.start)
    end = start + timedelta(minutes=args.minutes)
    for topic in args.topics:
        target = topic.replace(".raw", f".{args.target_suffix}")
        events = load_events(topic, start, end)
        print(f"{topic}: {len(events):,} events in [{start}, {end}) -> {target}")
        sent = replay(events, target, args.speed)
        print(f"{target}: delivered {sent:,}")


if __name__ == "__main__":
    main()