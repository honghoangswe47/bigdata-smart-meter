"""Send a small batch of fake smart-meter readings to Kafka (smoke test).

Run:  docker compose run --rm tools python scripts/smoke_producer.py [count]
"""
import json
import os
import random
import sys
import uuid
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer

TOPIC = "smoke-readings"
DISTRICTS = ["D1", "D2", "D3", "D5", "D7"]


def main() -> None:
    count = int(sys.argv[1]) if len(sys.argv) > 1 else 200
    producer = Producer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")})
    start = datetime.now(timezone.utc) - timedelta(minutes=count)

    for i in range(count):
        meter = f"m-{random.randint(1, 50):03d}"
        reading = {
            "reading_id": str(uuid.uuid4()),
            "meter_id": meter,
            "timestamp": (start + timedelta(minutes=i)).isoformat(),
            "kwh": round(random.uniform(0.1, 2.5), 3),
            "voltage": round(random.gauss(230, 4), 1),
            "district": random.choice(DISTRICTS),
        }
        producer.produce(TOPIC, key=meter, value=json.dumps(reading))
        producer.poll(0)

    remaining = producer.flush(15)
    if remaining:
        sys.exit(f"FAIL: {remaining} messages not delivered to Kafka")
    print(f"OK: sent {count} readings to topic '{TOPIC}'")


if __name__ == "__main__":
    main()
