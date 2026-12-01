"""Interim producer: replay Member B's mock readings into the Kafka topic `meter-readings`.

Bridges the gap until the real meter simulator (WBS 2.3.1/2.3.2, src/ingestion/) lands:
it reuses src/harness/mock_stream_generator.py, so the messages already follow the
interface contract (meter_id, timestamp, kWh, voltage, district) and include invalid
records, anomalies and late events. Keyed by meter_id, like the real producer will be.

Run:  docker compose run --rm tools python scripts/replay_mock_to_kafka.py --num-meters 200 --num-batches 10
"""
from __future__ import annotations

import argparse
import json
import os
import random
import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

from confluent_kafka import Producer

from src.harness.mock_stream_generator import generate_batch_lines, load_meters


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--num-meters", type=int, default=200)
    parser.add_argument("--num-batches", type=int, default=10)
    parser.add_argument("--step-minutes", type=int, default=1)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--profile", type=Path, default=Path("data/profiles/load_profiles.json"))
    parser.add_argument("--metadata", type=Path, default=Path("data/metadata/meters_metadata.csv"))
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "meter-readings"))
    args = parser.parse_args()

    profiles = json.loads(args.profile.read_text(encoding="utf-8"))
    meters = load_meters(args.metadata, limit=args.num_meters)
    rng = random.Random(args.seed)
    # Event time starts "now" minus the replayed span, so Kibana's default time range shows it.
    start = datetime.now(timezone.utc).replace(second=0, microsecond=0) - timedelta(
        minutes=args.num_batches * args.step_minutes
    )
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                         "linger.ms": 20})

    sent = 0
    for b in range(args.num_batches):
        lines, _ = generate_batch_lines(meters, profiles, start + timedelta(minutes=b * args.step_minutes), rng)
        for line in lines:
            try:
                key = json.loads(line).get("meter_id") or None
            except json.JSONDecodeError:
                key = None  # malformed record on purpose; Spark routes it to meter-readings-invalid
            producer.produce(args.topic, key=key, value=line)
            producer.poll(0)
            sent += 1

    remaining = producer.flush(30)
    if remaining:
        sys.exit(f"FAIL: {remaining} messages not delivered to Kafka")
    print(f"OK: sent {sent} readings for {len(meters)} meters to topic '{args.topic}'")


if __name__ == "__main__":
    main()
