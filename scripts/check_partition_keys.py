"""Check that every meter's readings land in exactly one Kafka partition (WBS 2.3.2).

Reads the topic from the beginning (up to --max-messages) and maps key -> partitions.

Run:  docker compose run --rm tools python scripts/check_partition_keys.py [--max-messages 200000]
"""
from __future__ import annotations

import argparse
import os
import sys
import uuid
from collections import Counter, defaultdict

from confluent_kafka import Consumer, TopicPartition


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "meter-readings"))
    parser.add_argument("--max-messages", type=int, default=200_000)
    args = parser.parse_args()

    consumer = Consumer({
        "bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "group.id": f"partition-check-{uuid.uuid4()}",
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    meta = consumer.list_topics(args.topic, timeout=10).topics[args.topic]
    partitions = sorted(meta.partitions)
    ends = {p: consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=10)[1] for p in partitions}
    consumer.assign([TopicPartition(args.topic, p, 0) for p in partitions])

    key_parts: dict[bytes, set[int]] = defaultdict(set)
    per_partition: Counter = Counter()
    seen = 0
    done = {p for p in partitions if ends[p] == 0}
    while seen < args.max_messages and len(done) < len(partitions):
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        seen += 1
        per_partition[msg.partition()] += 1
        if msg.key():
            key_parts[msg.key()].add(msg.partition())
        if msg.offset() + 1 >= ends[msg.partition()]:
            done.add(msg.partition())
    consumer.close()

    split = {k.decode(): sorted(v) for k, v in key_parts.items() if len(v) > 1}
    print(f"messages read: {seen:,}; distinct keys: {len(key_parts):,}; per partition: {dict(sorted(per_partition.items()))}")
    if split:
        print(f"FAIL: {len(split)} key(s) in more than one partition, e.g. {list(split.items())[:3]}")
        sys.exit(1)
    print("PASS: every key maps to exactly one partition")


if __name__ == "__main__":
    main()
