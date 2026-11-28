"""Local mock stream generator so Member B can test Spark Structured Streaming
offline using Spark's file source without waiting for Member A's Kafka stack.

Emits JSON lines conforming strictly to the WBS 2.1.2 Kafka message schema:
  {"meter_id", "timestamp", "kWh", "voltage", "district"}
along with controlled bad records, anomalies, and late events for testing.
"""

from __future__ import annotations

import argparse
import csv
import json
import random
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any


def load_meters(metadata_csv: Path, limit: int | None = None) -> list[dict[str, Any]]:
    meters: list[dict[str, Any]] = []
    with metadata_csv.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            meters.append(row)
            if limit is not None and len(meters) >= limit:
                break
    if not meters:
        raise ValueError(f"No meter rows loaded from {metadata_csv}")
    return meters


def generate_batch_lines(
    meters: list[dict[str, Any]],
    profiles: dict[str, Any],
    event_time: datetime,
    rng: random.Random,
    invalid_rate: float = 0.02,
    anomaly_rate: float = 0.03,
    late_rate: float = 0.02,
) -> tuple[list[str], dict[str, int]]:
    """Generate one micro-batch of raw JSON strings plus ground-truth counters."""
    lines: list[str] = []
    stats = {"valid": 0, "invalid": 0, "anomaly_injected": 0, "late_injected": 0}
    hour = event_time.hour
    v_mean = float(profiles["voltage"]["mean"])
    v_std = float(profiles["voltage"]["std"])
    customer_profiles = profiles["customer_profiles"]

    for meter in meters:
        roll = rng.random()
        if roll < invalid_rate:
            stats["invalid"] += 1
            kind = rng.choice(["malformed_json", "negative_kwh", "missing_meter", "bad_voltage", "bad_ts"])
            if kind == "malformed_json":
                lines.append('{"meter_id": "MTR-BROKEN", "kWh": ')
            elif kind == "negative_kwh":
                lines.append(
                    json.dumps(
                        {
                            "meter_id": meter["meter_id"],
                            "timestamp": event_time.isoformat().replace("+00:00", "Z"),
                            "kWh": -2.5,
                            "voltage": round(v_mean, 2),
                            "district": meter["district"],
                        }
                    )
                )
            elif kind == "missing_meter":
                lines.append(
                    json.dumps(
                        {
                            "meter_id": "",
                            "timestamp": event_time.isoformat().replace("+00:00", "Z"),
                            "kWh": 1.2,
                            "voltage": round(v_mean, 2),
                            "district": meter["district"],
                        }
                    )
                )
            elif kind == "bad_voltage":
                lines.append(
                    json.dumps(
                        {
                            "meter_id": meter["meter_id"],
                            "timestamp": event_time.isoformat().replace("+00:00", "Z"),
                            "kWh": 1.2,
                            "voltage": 999.0,
                            "district": meter["district"],
                        }
                    )
                )
            else:
                lines.append(
                    json.dumps(
                        {
                            "meter_id": meter["meter_id"],
                            "timestamp": "not-a-timestamp",
                            "kWh": 1.2,
                            "voltage": round(v_mean, 2),
                            "district": meter["district"],
                        }
                    )
                )
            continue

        ctype = meter["customer_type"]
        prof = customer_profiles[ctype]
        mean_kwh = float(prof["hourly_kwh_mean"][hour])
        std_kwh = float(prof["hourly_kwh_std"][hour])

        kwh = max(0.05, rng.gauss(mean_kwh, std_kwh * 0.6))
        voltage = rng.gauss(v_mean, v_std)
        ts = event_time

        if rng.random() < late_rate:
            # Delay 5-10 minutes to test watermark late-event behavior
            ts = event_time - timedelta(minutes=rng.randint(5, 10))
            stats["late_injected"] += 1

        if rng.random() < anomaly_rate:
            stats["anomaly_injected"] += 1
            atype = rng.choice(["spike", "zero_drop", "voltage_sag", "voltage_swell"])
            if atype == "spike":
                kwh = min(450.0, mean_kwh + std_kwh * rng.uniform(5.0, 7.0))
            elif atype == "zero_drop":
                kwh = 0.001
            elif atype == "voltage_sag":
                voltage = rng.uniform(180.0, 200.0)
            else:
                voltage = rng.uniform(258.0, 275.0)

        stats["valid"] += 1
        lines.append(
            json.dumps(
                {
                    "meter_id": meter["meter_id"],
                    "timestamp": ts.isoformat().replace("+00:00", "Z"),
                    "kWh": round(kwh, 4),
                    "voltage": round(voltage, 2),
                    "district": meter["district"],
                }
            )
        )

    return lines, stats


def main() -> None:
    parser = argparse.ArgumentParser(description="Generate local mock JSONL meter reading batches.")
    parser.add_argument("--profile", type=Path, default=Path("data/profiles/load_profiles.json"))
    parser.add_argument("--metadata", type=Path, default=Path("data/metadata/meters_metadata.csv"))
    parser.add_argument("--output", type=Path, default=Path("data/sample/sample_readings.jsonl"))
    parser.add_argument(
        "--stream-dir",
        type=Path,
        default=None,
        help="If set, writes one JSONL file per batch into this directory (for Spark file streaming).",
    )
    parser.add_argument("--num-meters", type=int, default=100)
    parser.add_argument("--num-batches", type=int, default=6)
    parser.add_argument("--step-minutes", type=int, default=1)
    parser.add_argument("--sleep-seconds", type=float, default=0.0)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()

    profiles = json.loads(args.profile.read_text(encoding="utf-8"))
    meters = load_meters(args.metadata, limit=args.num_meters)
    rng = random.Random(args.seed)
    base_time = datetime(2026, 11, 20, 19, 0, 0, tzinfo=timezone.utc)

    totals = {"valid": 0, "invalid": 0, "anomaly_injected": 0, "late_injected": 0}
    all_lines: list[str] = []

    if args.stream_dir:
        args.stream_dir.mkdir(parents=True, exist_ok=True)

    for b in range(args.num_batches):
        batch_time = base_time + timedelta(minutes=b * args.step_minutes)
        lines, stats = generate_batch_lines(meters, profiles, batch_time, rng)
        for k in totals:
            totals[k] += stats[k]

        if args.stream_dir:
            batch_file = args.stream_dir / f"batch_{b:04d}.jsonl"
            # Atomic write pattern (write tmp then rename) so Spark never reads partial files
            tmp_file = args.stream_dir / f".batch_{b:04d}.jsonl.tmp"
            tmp_file.write_text("\n".join(lines) + "\n", encoding="utf-8")
            tmp_file.replace(batch_file)
            print(f"Wrote {len(lines)} lines -> {batch_file}")
            if args.sleep_seconds > 0 and b + 1 < args.num_batches:
                time.sleep(args.sleep_seconds)
        else:
            all_lines.extend(lines)

    if not args.stream_dir:
        args.output.parent.mkdir(parents=True, exist_ok=True)
        args.output.write_text("\n".join(all_lines) + "\n", encoding="utf-8")
        print(f"Wrote {len(all_lines)} lines -> {args.output}")

    print(f"Summary: {json.dumps(totals)}")


if __name__ == "__main__":
    main()
