"""Sample Kafka consumer lag of the Spark pipeline every few seconds (WBS 2.6.3).

Spark's Kafka source keeps offsets in its checkpoint, not in a Kafka consumer group, so
`kafka-consumer-groups.sh` shows nothing. Lag here = topic log-end offset − the offset the
query has processed (`end_offsets` in the progress log written by src/monitoring/progress_listener.py),
summed over partitions.

Run:  docker compose run --rm tools python perf/lag_monitor.py --progress-log perf/results/<run>/progress.jsonl \
          --out perf/results/<run>/lag.jsonl --duration 360
"""
from __future__ import annotations

import argparse
import json
import os
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, TopicPartition


def latest_processed(progress_log: Path, query: str, topic: str) -> dict[int, int] | None:
    """Per-partition offsets the given query has processed, from the last matching progress record."""
    if not progress_log.exists():
        return None
    latest = None
    with progress_log.open("r", encoding="utf-8") as fh:
        for line in fh:
            try:
                rec = json.loads(line)
            except json.JSONDecodeError:
                continue
            if rec.get("query") == query and rec.get("end_offsets", {}).get(topic):
                latest = rec["end_offsets"][topic]
    return {int(p): int(o) for p, o in latest.items()} if latest else None


def compute_lag(log_end: dict[int, int], processed: dict[int, int] | None) -> int | None:
    if processed is None:
        return None
    return sum(max(0, end - processed.get(p, 0)) for p, end in log_end.items())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--progress-log", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "meter-readings"))
    parser.add_argument("--query", default="meter-readings-enriched", help="Query whose progress is measured")
    parser.add_argument("--interval", type=float, default=5.0)
    parser.add_argument("--duration", type=float, required=True)
    args = parser.parse_args()

    consumer = Consumer({"bootstrap.servers": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
                         "group.id": f"lag-monitor-{uuid.uuid4()}", "enable.auto.commit": False})
    args.out.parent.mkdir(parents=True, exist_ok=True)
    t_end = time.monotonic() + args.duration
    with args.out.open("a", encoding="utf-8") as out:
        while time.monotonic() < t_end:
            parts = consumer.list_topics(args.topic, timeout=10).topics[args.topic].partitions
            log_end = {p: consumer.get_watermark_offsets(TopicPartition(args.topic, p), timeout=10)[1] for p in parts}
            processed = latest_processed(args.progress_log, args.query, args.topic)
            rec = {"timestamp": datetime.now(timezone.utc).isoformat(), "log_end": log_end,
                   "processed": processed, "lag": compute_lag(log_end, processed)}
            out.write(json.dumps(rec) + "\n")
            out.flush()
            time.sleep(args.interval)
    consumer.close()


if __name__ == "__main__":
    main()
