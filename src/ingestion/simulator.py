"""WBS 2.3.1 + 2.3.2: smart-meter simulator and Kafka producer.

Every meter in the metadata CSV sends one reading per interval to the Kafka topic
`meter-readings`, keyed by meter_id (docs/interface_contract.md, Interface 1).

Decisions it implements:
- C1: `kWh` is the energy used in the interval. The value is drawn from the meter's
  hourly load profile (kWh per hour, by customer type and UTC hour of the simulated
  clock) and scaled by interval_s / 3600.
- C2: the Kafka record timestamp is the send time (CreateTime), used for latency.
- C6: meters come from data/metadata/meters_metadata.csv (or the 10k file).

Injected faults (each recorded in a ground-truth CSV, so precision/recall can be measured):
  anomalies   spike, zero_drop, voltage_sag, voltage_swell
  missing     one reading skipped
  outage      meter silent for 1-4 simulated minutes (every skipped interval is logged)
  invalid     malformed_json, negative_kwh, missing_meter, bad_voltage, bad_ts
  late        sent 5-10 minutes after its event_time (the timestamp stays true)

Normal kWh is a normal draw around the profile mean, resampled when it falls below a
standby floor (STANDBY_FRACTION x mean): a real meter never reads exactly 0 unless the
supply is cut, so a zero only ever comes from an injected zero_drop. A symmetric
distribution is used on purpose: a lognormal with the profile's spread (CV 0.4 for
residential) puts about 1.2 % of normal readings above +3 sigma, which the z-score
detector would report as spikes.

Run:
  docker compose run --rm tools python -m src.ingestion.simulator --num-meters 1000 --interval-seconds 1 --duration 300
"""

from __future__ import annotations

import argparse
import csv
import json
import multiprocessing as mp
import os
import queue
import random
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterable

ANOMALY_KINDS = ("spike", "zero_drop", "voltage_sag", "voltage_swell")
INVALID_KINDS = ("malformed_json", "negative_kwh", "missing_meter", "bad_voltage", "bad_ts")
STANDBY_FRACTION = 0.1  # normal readings never fall below 10 % of the hourly mean (fridge, standby)


# ── Data loading ────────────────────────────────────────────────────────────


@dataclass(frozen=True)
class Meter:
    meter_id: str
    district: str
    customer_type: str


def load_meters(metadata_csv: Path, limit: int | None = None) -> list[Meter]:
    meters: list[Meter] = []
    with metadata_csv.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            meters.append(Meter(row["meter_id"].strip(), row["district"].strip(), row["customer_type"].strip()))
            if limit is not None and len(meters) >= limit:
                break
    if not meters:
        raise ValueError(f"No meters in {metadata_csv}")
    if limit is not None and len(meters) < limit:
        raise ValueError(
            f"{metadata_csv} has only {len(meters)} meters but {limit} were requested; "
            "use --metadata data/metadata/meters_metadata_10k.csv"
        )
    return meters


def load_profiles(path: Path) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


# ── Reading generation (pure Python, no Kafka: unit-testable) ───────────────


@dataclass
class FaultRates:
    """Per-reading probabilities, plus outages per meter per simulated hour.

    Outages are counted per hour, not per reading, so the same setting gives the same number
    of outages at a 1 s and a 10 s interval.
    """

    anomaly: float = 0.02
    missing: float = 0.005
    invalid: float = 0.01
    late: float = 0.01
    outage_per_hour: float = 0.2
    outage_min_s: float = 60.0
    outage_max_s: float = 240.0

    def validate(self) -> None:
        for name in ("anomaly", "missing", "invalid", "late"):
            value = getattr(self, name)
            if not 0.0 <= value <= 1.0:
                raise ValueError(f"{name} rate must be in [0, 1], got {value}")
        if self.anomaly + self.missing + self.invalid > 1.0:
            raise ValueError("anomaly + missing + invalid rates must not exceed 1")
        if self.outage_per_hour < 0:
            raise ValueError(f"outage_per_hour must be >= 0, got {self.outage_per_hour}")
        if not 0.0 < self.outage_min_s <= self.outage_max_s:
            raise ValueError("outage durations must satisfy 0 < min <= max")


@dataclass
class Message:
    key: str
    value: str


@dataclass
class GroundTruth:
    meter_id: str
    event_time: str
    kind: str  # e.g. spike, missing_reading, outage, invalid:bad_ts, late


@dataclass
class ReadingGenerator:
    """Builds one interval of readings for a set of meters."""

    profiles: dict[str, Any]
    interval_s: float
    rates: FaultRates = field(default_factory=FaultRates)
    seed: int | None = 42

    def __post_init__(self) -> None:
        if self.interval_s <= 0:
            raise ValueError("interval_s must be positive")
        self.rates.validate()
        self.rng = random.Random(self.seed)
        self.scale = self.interval_s / 3600.0  # C1: hourly profile -> energy in the interval
        volt = self.profiles.get("voltage", {})
        self.v_mean = float(volt.get("mean", 230.0))
        self.v_std = float(volt.get("std", 3.0))
        self.customer_profiles = self.profiles["customer_profiles"]
        # Late readings waiting to be sent: (release event_time, message), in injection order.
        self._held: list[tuple[datetime, Message]] = []
        # Meters in an outage: meter_id -> simulated time the outage ends.
        self._silent_until: dict[str, datetime] = {}
        self.outage_p = min(1.0, self.rates.outage_per_hour * self.interval_s / 3600.0)

    @staticmethod
    def iso(ts: datetime) -> str:
        return ts.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")

    def expected_kwh(self, customer_type: str, hour: int) -> tuple[float, float]:
        prof = self.customer_profiles.get(customer_type) or self.customer_profiles["residential"]
        return float(prof["hourly_kwh_mean"][hour]) * self.scale, float(prof["hourly_kwh_std"][hour]) * self.scale

    def normal_kwh(self, mean: float, std: float) -> float:
        """Normal draw around `mean`, resampled below the standby floor (never 0)."""
        floor = STANDBY_FRACTION * mean
        for _ in range(10):
            value = self.rng.gauss(mean, std)
            if value >= floor:
                return value
        return floor

    def drain_held(self) -> list[Message]:
        """Late readings not yet released; sent when a run stops so none is lost."""
        held, self._held = [msg for _, msg in self._held], []
        return held

    def _invalid_payload(self, meter: Meter, kind: str, ts: str, kwh: float, voltage: float) -> str:
        base = {"meter_id": meter.meter_id, "timestamp": ts, "kWh": round(kwh, 6),
                "voltage": round(voltage, 2), "district": meter.district}
        if kind == "malformed_json":
            return '{"meter_id": "' + meter.meter_id + '", "kWh": '
        if kind == "negative_kwh":
            base["kWh"] = -abs(round(kwh, 6) or 1.0)
        elif kind == "missing_meter":
            base["meter_id"] = ""
        elif kind == "bad_voltage":
            base["voltage"] = 999.0
        elif kind == "bad_ts":
            base["timestamp"] = "not-a-timestamp"
        return json.dumps(base)

    def tick(self, meters: Iterable[Meter], event_time: datetime) -> tuple[list[Message], list[GroundTruth]]:
        """One interval: at most one message per meter, plus the faults injected into it.

        Messages start with the late readings of earlier intervals that are now due.
        A late reading of this interval is held back instead of being returned.
        """
        rng, rates = self.rng, self.rates
        hour = event_time.astimezone(timezone.utc).hour  # hour_of_day is UTC on both sides (C1)
        tick_iso = self.iso(event_time)
        messages: list[Message] = [msg for due, msg in self._held if due <= event_time]
        self._held = [(due, msg) for due, msg in self._held if due > event_time]
        truth: list[GroundTruth] = []

        for meter in meters:
            until = self._silent_until.get(meter.meter_id)
            back_online = until is not None and event_time >= until
            if back_online:  # the meter reports at least once before another outage can start
                del self._silent_until[meter.meter_id]
                until = None
            if until is None and not back_online and self.outage_p and rng.random() < self.outage_p:
                until = event_time + timedelta(seconds=rng.uniform(rates.outage_min_s, rates.outage_max_s))
                self._silent_until[meter.meter_id] = until
            if until is not None:
                truth.append(GroundTruth(meter.meter_id, tick_iso, "outage"))
                continue

            mean, std = self.expected_kwh(meter.customer_type, hour)
            kwh = self.normal_kwh(mean, std)
            voltage = rng.gauss(self.v_mean, self.v_std)
            roll = rng.random()

            if roll < rates.missing:
                truth.append(GroundTruth(meter.meter_id, tick_iso, "missing_reading"))
                continue
            if roll < rates.missing + rates.invalid:
                kind = rng.choice(INVALID_KINDS)
                truth.append(GroundTruth(meter.meter_id, tick_iso, f"invalid:{kind}"))
                messages.append(Message(meter.meter_id, self._invalid_payload(meter, kind, tick_iso, kwh, voltage)))
                continue
            if roll < rates.missing + rates.invalid + rates.anomaly:
                kind = rng.choice(ANOMALY_KINDS)
                if kind == "spike":
                    kwh = mean + std * rng.uniform(5.0, 7.0)
                elif kind == "zero_drop":
                    kwh = 0.0
                elif kind == "voltage_sag":
                    voltage = rng.uniform(180.0, 200.0)
                else:
                    voltage = rng.uniform(258.0, 275.0)
                truth.append(GroundTruth(meter.meter_id, tick_iso, kind))

            payload = {
                "meter_id": meter.meter_id,
                "timestamp": tick_iso,  # always the true event time, also for late readings
                "kWh": round(kwh, 6),
                "voltage": round(voltage, 2),
                "district": meter.district,
            }
            msg = Message(meter.meter_id, json.dumps(payload))
            if rng.random() < rates.late:
                release = event_time + timedelta(minutes=rng.randint(5, 10))
                self._held.append((release, msg))
                truth.append(GroundTruth(meter.meter_id, tick_iso, "late"))
            else:
                messages.append(msg)
        return messages, truth


# ── Clock and rate control ──────────────────────────────────────────────────


class SimClock:
    """Simulated clock: `time_scale` simulated seconds per real second, starting at `start`."""

    def __init__(self, start: datetime, time_scale: float = 1.0, real_now: Callable[[], float] = time.monotonic):
        if time_scale <= 0:
            raise ValueError("time_scale must be positive")
        self.start, self.time_scale, self._real_now = start, time_scale, real_now
        self._t0 = real_now()

    def tick_time(self, tick: int, interval_s: float) -> datetime:
        return self.start + timedelta(seconds=tick * interval_s)

    def real_offset(self, tick: int, interval_s: float) -> float:
        """Real seconds after start at which `tick` is due."""
        return tick * interval_s / self.time_scale


class TokenBucket:
    """Paces sends at `rate` messages per second, allowing a burst of `burst` messages."""

    def __init__(self, rate: float, burst: float | None = None, now: Callable[[], float] = time.monotonic,
                 sleep: Callable[[float], None] = time.sleep):
        if rate <= 0:
            raise ValueError("rate must be positive")
        self.rate = rate
        self.capacity = burst if burst is not None else max(1.0, rate * 0.05)
        self.tokens = self.capacity
        self._now, self._sleep = now, sleep
        self._last = now()

    def acquire(self, n: int = 1) -> None:
        """Take `n` tokens, then sleep off any deficit. `n` may exceed the burst size (chunked sends)."""
        t = self._now()
        self.tokens = min(self.capacity, self.tokens + (t - self._last) * self.rate)
        self._last = t
        self.tokens -= n
        if self.tokens < 0:
            self._sleep(-self.tokens / self.rate)
            t = self._now()
            self.tokens = min(self.capacity, self.tokens + (t - self._last) * self.rate)
            self._last = t


# ── Kafka producer ──────────────────────────────────────────────────────────


def producer_config(bootstrap: str) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap,
        "partitioner": "murmur2_random",   # same key hashing as Java clients: key -> fixed partition
        "linger.ms": 20,
        "batch.size": 131072,
        "compression.type": "lz4",
        "acks": "1",
        "queue.buffering.max.messages": 1_000_000,
    }


def make_kafka_producer(bootstrap: str):
    from confluent_kafka import Producer

    return Producer(producer_config(bootstrap))


def send(producer, topic: str, msg: Message) -> None:
    while True:
        try:
            producer.produce(topic, key=msg.key, value=msg.value)
            return
        except BufferError:  # local queue full: let librdkafka deliver, then retry
            producer.poll(0.05)


# ── Worker loop (one per process) ───────────────────────────────────────────


@dataclass
class RunConfig:
    topic: str
    bootstrap: str
    interval_s: float
    time_scale: float
    duration_s: float
    ticks: int | None
    rates: FaultRates
    seed: int
    start: datetime
    truth_path: Path | None


def run_worker(meters: list[Meter], profiles: dict[str, Any], cfg: RunConfig, worker_id: int,
               sent_counter=None, producer=None, stop_event=None) -> dict[str, int]:
    """Send readings for `meters` until duration/ticks run out. Returns counters."""
    gen = ReadingGenerator(profiles, cfg.interval_s, cfg.rates, seed=cfg.seed + worker_id)
    clock = SimClock(cfg.start, cfg.time_scale)
    tick_real = cfg.interval_s / cfg.time_scale
    bucket = TokenBucket(rate=len(meters) / tick_real, burst=max(1.0, len(meters) / tick_real * 0.05))
    producer = producer or make_kafka_producer(cfg.bootstrap)
    counts = {"sent": 0, "ticks": 0}
    truth_fh = truth_writer = None
    if cfg.truth_path is not None:
        cfg.truth_path.parent.mkdir(parents=True, exist_ok=True)
        truth_fh = cfg.truth_path.open("w", encoding="utf-8", newline="")
        truth_writer = csv.writer(truth_fh)
        truth_writer.writerow(["meter_id", "event_time", "kind"])

    t_start = time.monotonic()
    tick = 0
    try:
        while True:
            if cfg.ticks is not None and tick >= cfg.ticks:
                break
            if cfg.duration_s > 0 and time.monotonic() - t_start >= cfg.duration_s:
                break
            if stop_event is not None and stop_event.is_set():
                break
            # Do not run ahead of the simulated clock: wait until this tick is due.
            due = t_start + clock.real_offset(tick, cfg.interval_s)
            delay = due - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            messages, truth = gen.tick(meters, clock.tick_time(tick, cfg.interval_s))
            _send_all(producer, cfg.topic, messages, bucket, counts, sent_counter)
            if truth_writer is not None:
                for g in truth:
                    truth_writer.writerow([g.meter_id, g.event_time, g.kind])
            for g in truth:
                counts[g.kind] = counts.get(g.kind, 0) + 1
            tick += 1
            counts["ticks"] = tick
        # Late readings still held when the run stops are sent now (less than 5 minutes late).
        _send_all(producer, cfg.topic, gen.drain_held(), bucket, counts, sent_counter)
    finally:
        remaining = producer.flush(30)
        counts["undelivered"] = remaining
        if truth_fh is not None:
            truth_fh.close()
    return counts


def _send_all(producer, topic: str, messages: list[Message], bucket: TokenBucket, counts: dict[str, int],
              sent_counter=None) -> None:
    for i in range(0, len(messages), 100):
        chunk = messages[i:i + 100]
        bucket.acquire(len(chunk))
        for msg in chunk:
            send(producer, topic, msg)
        producer.poll(0)
        counts["sent"] += len(chunk)
        if sent_counter is not None:
            with sent_counter.get_lock():
                sent_counter.value += len(chunk)


def _worker_entry(meters, profiles, cfg, worker_id, sent_counter, stop_event, result_queue):
    try:
        result_queue.put((worker_id, run_worker(meters, profiles, cfg, worker_id, sent_counter, stop_event=stop_event)))
    except Exception as exc:  # noqa: BLE001
        result_queue.put((worker_id, {"error": repr(exc)}))


# ── CLI ─────────────────────────────────────────────────────────────────────


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Smart-meter simulator -> Kafka (WBS 2.3.1/2.3.2)")
    p.add_argument("--num-meters", type=int, default=1000)
    p.add_argument("--metadata", type=Path, default=Path("data/metadata/meters_metadata.csv"))
    p.add_argument("--profiles", type=Path, default=Path("data/profiles/load_profiles.json"))
    p.add_argument("--interval-seconds", type=float,
                   default=float(os.environ.get("READING_INTERVAL_SECONDS", "10")),
                   help="Simulated seconds between two readings of one meter (C1). Default: $READING_INTERVAL_SECONDS")
    p.add_argument("--time-scale", type=float, default=1.0,
                   help="Simulated seconds per real second. 1 = real time; 60 = one real second is one simulated minute")
    p.add_argument("--start", default=None, help="Simulated start time (ISO-8601 UTC). Default: now")
    p.add_argument("--duration", type=float, default=0.0, help="Real seconds to run (0 = until --ticks or Ctrl+C)")
    p.add_argument("--ticks", type=int, default=None, help="Number of intervals to send, then stop")
    p.add_argument("--anomaly-rate", type=float, default=0.02)
    p.add_argument("--missing-rate", type=float, default=0.005)
    p.add_argument("--invalid-rate", type=float, default=0.01)
    p.add_argument("--late-rate", type=float, default=0.01)
    p.add_argument("--outage-rate", type=float, default=0.2,
                   help="Outages per meter per simulated hour (0 = none)")
    p.add_argument("--outage-min-s", type=float, default=60.0, help="Shortest outage, simulated seconds")
    p.add_argument("--outage-max-s", type=float, default=240.0, help="Longest outage, simulated seconds")
    p.add_argument("--processes", type=int, default=1, help="Producer processes; each sends a slice of the meters")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--run-id", default=None, help="Name for the ground-truth files (default: sim-<timestamp>)")
    p.add_argument("--ground-truth-dir", type=Path, default=Path("perf/ground_truth"))
    p.add_argument("--no-ground-truth", action="store_true")
    p.add_argument("--topic", default=os.environ.get("KAFKA_TOPIC", "meter-readings"))
    p.add_argument("--bootstrap", default=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"))
    args = p.parse_args(argv)
    if args.duration <= 0 and args.ticks is None:
        p.error("give --duration or --ticks (or both)")
    if args.processes < 1:
        p.error("--processes must be >= 1")
    return args


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    meters = load_meters(args.metadata, limit=args.num_meters)
    profiles = load_profiles(args.profiles)
    start = (datetime.fromisoformat(args.start.replace("Z", "+00:00")) if args.start
             else datetime.now(timezone.utc)).astimezone(timezone.utc)
    run_id = args.run_id or f"sim-{datetime.now(timezone.utc):%Y%m%dT%H%M%SZ}"
    rates = FaultRates(args.anomaly_rate, args.missing_rate, args.invalid_rate, args.late_rate,
                       args.outage_rate, args.outage_min_s, args.outage_max_s)
    rates.validate()
    target_rate = len(meters) * args.time_scale / args.interval_seconds
    print(f"[sim] {run_id}: {len(meters)} meters, interval {args.interval_seconds}s, time-scale {args.time_scale}, "
          f"target {target_rate:,.0f} msg/s, {args.processes} process(es) -> {args.bootstrap}/{args.topic}", flush=True)

    slices = [meters[i::args.processes] for i in range(args.processes)]
    sent = mp.Value("q", 0)
    stop = mp.Event()
    results: mp.Queue = mp.Queue()
    procs = []
    for wid, chunk in enumerate(slices):
        truth_path = None if args.no_ground_truth else args.ground_truth_dir / f"{run_id}.p{wid}.csv"
        cfg = RunConfig(args.topic, args.bootstrap, args.interval_seconds, args.time_scale, args.duration,
                        args.ticks, rates, args.seed, start, truth_path)
        proc = mp.Process(target=_worker_entry, args=(chunk, profiles, cfg, wid, sent, stop, results), daemon=True)
        proc.start()
        procs.append(proc)

    t0 = last_t = time.monotonic()
    last_sent = 0
    collected: list[tuple[int, dict[str, Any]]] = []
    try:
        # Drain results while waiting: a child that has put a result cannot exit until it is read.
        while len(collected) < len(procs):
            try:
                collected.append(results.get(timeout=0.5))
            except queue.Empty:
                if not any(p.is_alive() for p in procs):
                    break
            now = time.monotonic()
            if now - last_t >= 5.0:
                total = sent.value
                print(f"[sim] t={now - t0:6.1f}s sent={total:,} rate={(total - last_sent) / (now - last_t):,.0f} msg/s "
                      f"(target {target_rate:,.0f})", flush=True)
                last_t, last_sent = now, total
    except KeyboardInterrupt:
        print("[sim] stopping...", flush=True)
        stop.set()
        while len(collected) < len(procs):
            try:
                collected.append(results.get(timeout=60))
            except queue.Empty:
                break
    for proc in procs:
        proc.join(timeout=10)

    elapsed = time.monotonic() - t0
    totals: dict[str, Any] = {}
    errors = []
    for wid, counts in collected:
        if "error" in counts:
            errors.append(f"worker {wid}: {counts['error']}")
            continue
        for k, v in counts.items():
            totals[k] = max(totals.get(k, 0), v) if k == "ticks" else totals.get(k, 0) + v

    if not args.no_ground_truth:  # merge per-process ground truth into one file
        merged = args.ground_truth_dir / f"{run_id}.csv"
        with merged.open("w", encoding="utf-8", newline="") as out:
            out.write("meter_id,event_time,kind\n")
            for wid in range(args.processes):
                part = args.ground_truth_dir / f"{run_id}.p{wid}.csv"
                if part.exists():
                    lines = part.read_text(encoding="utf-8").splitlines()[1:]
                    if lines:
                        out.write("\n".join(lines) + "\n")
                    part.unlink()
        totals["ground_truth_file"] = str(merged)

    totals.update({"run_id": run_id, "meters": len(meters), "elapsed_s": round(elapsed, 2),
                   "achieved_rate_msg_s": round(totals.get("sent", 0) / elapsed, 1) if elapsed else 0.0,
                   "target_rate_msg_s": round(target_rate, 1)})
    if not args.no_ground_truth:
        (args.ground_truth_dir / f"{run_id}.summary.json").write_text(json.dumps(totals, indent=2), encoding="utf-8")
    print(f"[sim] summary: {json.dumps(totals)}", flush=True)
    if errors:
        sys.exit("FAIL: " + "; ".join(errors))
    if totals.get("undelivered"):
        sys.exit(f"FAIL: {totals['undelivered']} messages not delivered")


if __name__ == "__main__":
    main()
