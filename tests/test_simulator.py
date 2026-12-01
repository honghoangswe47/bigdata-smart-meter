"""Unit tests for the meter simulator (WBS 2.3.1/2.3.2). Pure Python, no Kafka needed."""

from __future__ import annotations

import json
import unittest
from collections import Counter
from datetime import datetime, timedelta, timezone
from pathlib import Path

from src.ingestion.simulator import (
    FaultRates,
    Meter,
    ReadingGenerator,
    RunConfig,
    STANDBY_FRACTION,
    SimClock,
    TokenBucket,
    load_meters,
    load_profiles,
    producer_config,
    run_worker,
)

ROOT = Path(__file__).resolve().parents[1]
PROFILES = load_profiles(ROOT / "data/profiles/load_profiles.json")
METERS = load_meters(ROOT / "data/metadata/meters_metadata.csv", limit=200)
T0 = datetime(2026, 12, 1, 19, 0, tzinfo=timezone.utc)
NO_FAULTS = FaultRates(anomaly=0.0, missing=0.0, invalid=0.0, late=0.0, outage_per_hour=0.0)


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[tuple[str, str, str]] = []

    def produce(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))

    def poll(self, _timeout=0):
        return 0

    def flush(self, _timeout=None):
        return 0


class TestPayloadContract(unittest.TestCase):
    def test_payload_matches_interface_contract(self) -> None:
        gen = ReadingGenerator(PROFILES, interval_s=10, rates=NO_FAULTS, seed=1)
        messages, truth = gen.tick(METERS, T0)
        self.assertEqual(len(messages), len(METERS))
        self.assertEqual(truth, [])
        for msg in messages:
            payload = json.loads(msg.value)
            self.assertEqual(set(payload), {"meter_id", "timestamp", "kWh", "voltage", "district"})
            self.assertEqual(msg.key, payload["meter_id"])  # keyed by meter_id -> same partition per meter
            self.assertEqual(payload["timestamp"], "2026-12-01T19:00:00.000Z")
            self.assertGreaterEqual(payload["kWh"], 0.0)
            self.assertTrue(100.0 <= payload["voltage"] <= 300.0)

    def test_key_is_always_the_physical_meter_even_for_invalid_records(self) -> None:
        gen = ReadingGenerator(PROFILES, interval_s=10, rates=FaultRates(0, 0, 1.0, 0, outage_per_hour=0), seed=3)
        messages, truth = gen.tick(METERS, T0)
        self.assertEqual([m.key for m in messages], [m.meter_id for m in METERS])
        self.assertTrue(all(t.kind.startswith("invalid:") for t in truth))
        self.assertGreater(len({t.kind for t in truth}), 3)  # several invalid kinds are produced


class TestKwhScaling(unittest.TestCase):
    def test_kwh_is_energy_in_the_interval(self) -> None:
        """C1: mean kWh per reading = hourly profile mean x interval / 3600."""
        meter = [Meter("MTR-X", "D1", "residential")] * 4000
        hourly_mean = PROFILES["customer_profiles"]["residential"]["hourly_kwh_mean"][19]
        for interval in (1, 60, 900):
            gen = ReadingGenerator(PROFILES, interval_s=interval, rates=NO_FAULTS, seed=7)
            msgs, _ = gen.tick(meter, T0)
            mean = sum(json.loads(m.value)["kWh"] for m in msgs) / len(msgs)
            self.assertAlmostEqual(mean / (hourly_mean * interval / 3600), 1.0, delta=0.05)

    def test_uses_utc_hour_of_simulated_clock(self) -> None:
        gen = ReadingGenerator(PROFILES, interval_s=3600, rates=NO_FAULTS, seed=1)
        night = gen.expected_kwh("residential", 3)[0]
        evening = gen.expected_kwh("residential", 20)[0]
        self.assertGreater(evening, night * 2)


class TestFaultInjection(unittest.TestCase):
    def test_fault_counts_follow_rates(self) -> None:
        meters = METERS * 50  # 10,000 readings
        rates = FaultRates(anomaly=0.04, missing=0.02, invalid=0.02, late=0.03, outage_per_hour=0)
        gen = ReadingGenerator(PROFILES, interval_s=10, rates=rates, seed=11)
        messages, truth = gen.tick(meters, T0)
        kinds = Counter("invalid" if t.kind.startswith("invalid:") else t.kind for t in truth)
        n = len(meters)
        self.assertAlmostEqual(kinds["missing_reading"] / n, 0.02, delta=0.006)
        self.assertAlmostEqual(kinds["invalid"] / n, 0.02, delta=0.006)
        anomalies = sum(kinds[k] for k in ("spike", "zero_drop", "voltage_sag", "voltage_swell"))
        self.assertAlmostEqual(anomalies / n, 0.04, delta=0.008)
        self.assertAlmostEqual(kinds["late"] / n, 0.03, delta=0.008)
        # Late readings are held back, not lost: they come out of drain_held (or a later tick).
        self.assertEqual(len(messages), n - kinds["missing_reading"] - kinds["late"])
        self.assertEqual(len(gen.drain_held()), kinds["late"])

    def test_injected_values_match_their_kind(self) -> None:
        gen = ReadingGenerator(PROFILES, interval_s=60, rates=FaultRates(anomaly=1.0, missing=0, invalid=0, late=0, outage_per_hour=0), seed=5)
        messages, truth = gen.tick(METERS, T0)
        for msg, gt in zip(messages, truth):
            payload = json.loads(msg.value)
            mean, std = gen.expected_kwh("residential", 19)
            if gt.kind == "zero_drop":
                self.assertEqual(payload["kWh"], 0.0)
            elif gt.kind == "voltage_sag":
                self.assertLess(payload["voltage"], 207.0)
            elif gt.kind == "voltage_swell":
                self.assertGreater(payload["voltage"], 253.0)

    def test_late_readings_keep_their_timestamp_and_arrive_5_to_10_minutes_later(self) -> None:
        gen = ReadingGenerator(PROFILES, interval_s=60, rates=FaultRates(0, 0, 0, late=1.0, outage_per_hour=0), seed=2)
        messages, truth = gen.tick(METERS, T0)
        self.assertEqual(messages, [])  # every reading of this interval is held back
        self.assertEqual({(t.kind, t.event_time) for t in truth}, {("late", "2026-12-01T19:00:00.000Z")})
        released_at: dict[str, int] = {}
        for minute in range(1, 11):
            gen.rates = NO_FAULTS
            msgs, _ = gen.tick(METERS, T0 + timedelta(minutes=minute))
            for m in msgs:
                payload = json.loads(m.value)
                if payload["timestamp"] == "2026-12-01T19:00:00.000Z":  # true event time is kept
                    released_at[m.key] = minute
        self.assertEqual(len(released_at), len(METERS))  # each released exactly once, none lost
        self.assertTrue(all(5 <= minute <= 10 for minute in released_at.values()))
        self.assertEqual(gen.drain_held(), [])

    def test_late_readings_still_held_are_sent_when_the_run_stops(self) -> None:
        fake = FakeProducer()
        cfg = RunConfig(topic="meter-readings", bootstrap="unused", interval_s=10, time_scale=1000.0,
                        duration_s=0, ticks=2, rates=FaultRates(0, 0, 0, late=0.5, outage_per_hour=0), seed=4, start=T0, truth_path=None)
        counts = run_worker(METERS[:50], PROFILES, cfg, worker_id=0, producer=fake)
        self.assertEqual(counts["sent"], 100)  # 2 ticks x 50 meters, late ones included
        self.assertGreater(counts["late"], 0)
        self.assertEqual(len({(k, json.loads(v)["timestamp"]) for _, k, v in fake.sent}), 100)  # no _id collisions

    def test_normal_readings_never_hit_zero(self) -> None:
        """Only an injected zero_drop may read 0; normal noise stays above the standby floor."""
        meters = [Meter("MTR-X", "D1", "residential")] * 20000
        gen = ReadingGenerator(PROFILES, interval_s=10, rates=NO_FAULTS, seed=3)
        for hour in (3, 19):
            mean, _ = gen.expected_kwh("residential", hour)
            msgs, _ = gen.tick(meters, T0.replace(hour=hour))
            values = [json.loads(m.value)["kWh"] for m in msgs]
            self.assertGreaterEqual(min(values), round(STANDBY_FRACTION * mean, 6))

    def test_outages_silence_a_meter_for_1_to_4_minutes(self) -> None:
        rates = FaultRates(0, 0, 0, 0, outage_per_hour=6.0)  # ~ one outage per meter every 10 min
        gen = ReadingGenerator(PROFILES, interval_s=10, rates=rates, seed=8)
        silent: dict[str, list[int]] = {}
        for tick in range(180):  # 30 simulated minutes
            msgs, truth = gen.tick(METERS, T0 + timedelta(seconds=10 * tick))
            sent = {m.key for m in msgs}
            for t in truth:
                self.assertEqual(t.kind, "outage")
                self.assertNotIn(t.meter_id, sent)  # a silent meter sends nothing
                silent.setdefault(t.meter_id, []).append(tick)
            self.assertEqual(len(msgs) + len(truth), len(METERS))
        runs = []
        for ticks in silent.values():
            start = prev = ticks[0]
            for t in ticks[1:] + [None]:
                if t != prev + 1:
                    runs.append((start, prev))
                    start = t
                prev = t if t is not None else prev
        finished = [b - a + 1 for a, b in runs if b < 179]
        self.assertGreater(len(finished), 100)
        self.assertTrue(all(6 <= n <= 24 for n in finished), sorted(set(finished)))  # 60-240 s at 10 s

    def test_outage_rate_is_per_hour_not_per_reading(self) -> None:
        rates = FaultRates(0, 0, 0, 0, outage_per_hour=0.5)
        for interval in (1, 10):
            gen = ReadingGenerator(PROFILES, interval_s=interval, rates=rates, seed=1)
            self.assertAlmostEqual(gen.outage_p * 3600 / interval, 0.5)

    def test_same_seed_same_stream(self) -> None:
        a = ReadingGenerator(PROFILES, 10, FaultRates(), seed=9).tick(METERS, T0)[0]
        b = ReadingGenerator(PROFILES, 10, FaultRates(), seed=9).tick(METERS, T0)[0]
        self.assertEqual([m.value for m in a], [m.value for m in b])

    def test_invalid_rates_rejected(self) -> None:
        with self.assertRaises(ValueError):
            FaultRates(anomaly=0.6, missing=0.3, invalid=0.3).validate()
        with self.assertRaises(ValueError):
            FaultRates(outage_min_s=300, outage_max_s=60).validate()


class TestClockRateAndWorker(unittest.TestCase):
    def test_sim_clock_and_time_scale(self) -> None:
        clock = SimClock(T0, time_scale=60)
        self.assertEqual(clock.tick_time(3, 900), datetime(2026, 12, 1, 19, 45, tzinfo=timezone.utc))
        self.assertAlmostEqual(clock.real_offset(4, 900), 60.0)  # 4 x 15 min at 60x = 1 real minute

    def test_token_bucket_paces_to_rate(self) -> None:
        t = [0.0]
        bucket = TokenBucket(rate=100.0, burst=1.0, now=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s))
        for _ in range(500):
            bucket.acquire()
        self.assertAlmostEqual(t[0], 4.99, delta=0.05)  # 500 msgs at 100 msg/s, first one free

    def test_token_bucket_accepts_chunks_larger_than_burst(self) -> None:
        t = [0.0]
        bucket = TokenBucket(rate=50.0, burst=2.5, now=lambda: t[0], sleep=lambda s: t.__setitem__(0, t[0] + s))
        for _ in range(10):
            bucket.acquire(100)  # 1,000 msgs at 50 msg/s ~ 20 s, never blocks forever
        self.assertAlmostEqual(t[0], 19.95, delta=0.1)

    def test_producer_uses_java_compatible_partitioner(self) -> None:
        self.assertEqual(producer_config("kafka:19092")["partitioner"], "murmur2_random")

    def test_run_worker_sends_every_tick_with_fake_producer(self) -> None:
        fake = FakeProducer()
        cfg = RunConfig(topic="meter-readings", bootstrap="unused", interval_s=10, time_scale=1000.0,
                        duration_s=0, ticks=3, rates=NO_FAULTS, seed=1, start=T0, truth_path=None)
        counts = run_worker(METERS[:50], PROFILES, cfg, worker_id=0, producer=fake)
        self.assertEqual(counts["sent"], 150)
        self.assertEqual(counts["ticks"], 3)
        stamps = sorted({json.loads(v)["timestamp"] for _, _, v in fake.sent})
        self.assertEqual(stamps, ["2026-12-01T19:00:00.000Z", "2026-12-01T19:00:10.000Z", "2026-12-01T19:00:20.000Z"])
        self.assertTrue(all(topic == "meter-readings" for topic, _, _ in fake.sent))


if __name__ == "__main__":
    unittest.main()
