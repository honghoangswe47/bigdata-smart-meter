"""Pure-Python unit tests verifying Member B's rules, profile derivation, mock harness,
and benchmark analysis. Runs directly on any Python 3.10+ environment without Docker/JVM.
"""

from __future__ import annotations

import csv
import json
import random
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from src.analysis.analyze_results import (
    load_benchmark_csv,
    render_markdown_table,
    save_charts,
    summarize_benchmarks,
)
from src.common.rules import (
    ReservoirSampler,
    classify_anomaly,
    compute_zscore,
    hash_meter_selected,
    rolling_mean_std,
    validate_reading,
)
from src.common.schemas import build_profile_baseline_rows
from src.harness.mock_stream_generator import generate_batch_lines
from src.profiles.derive_profiles import (
    build_default_profiles,
    derive_from_london_file,
    derive_from_uci_file,
    generate_meter_metadata,
)


class TestValidationRules(unittest.TestCase):
    def setUp(self) -> None:
        self.now = datetime(2026, 11, 20, 19, 10, 0, tzinfo=timezone.utc)
        self.valid_rec = {
            "meter_id": "MTR-00001",
            "timestamp": "2026-11-20T19:05:00Z",
            "kWh": 1.45,
            "voltage": 238.5,
            "district": "D1",
        }

    def test_valid_reading_passes(self) -> None:
        ok, reason = validate_reading(self.valid_rec, now_utc=self.now)
        self.assertTrue(ok)
        self.assertIsNone(reason)

    def test_lowercase_kwh_fallback_passes(self) -> None:
        rec = dict(self.valid_rec)
        rec["kwh"] = rec.pop("kWh")
        ok, reason = validate_reading(rec, now_utc=self.now)
        self.assertTrue(ok)
        self.assertIsNone(reason)

    def test_invalid_cases_return_expected_reasons(self) -> None:
        cases = [
            ({**self.valid_rec, "meter_id": "  "}, "missing_meter_id"),
            ({**self.valid_rec, "district": ""}, "missing_district"),
            ({**self.valid_rec, "timestamp": "bad-date"}, "invalid_timestamp"),
            ({**self.valid_rec, "timestamp": "2018-01-01T00:00:00Z"}, "timestamp_too_old"),
            ({**self.valid_rec, "timestamp": "2026-11-20T19:30:00Z"}, "timestamp_in_future"),
            ({**self.valid_rec, "kWh": float("nan")}, "invalid_kwh"),
            ({**self.valid_rec, "kWh": -0.5}, "kwh_out_of_range"),
            ({**self.valid_rec, "kWh": 999.0}, "kwh_out_of_range"),
            ({**self.valid_rec, "voltage": None}, "invalid_voltage"),
            ({**self.valid_rec, "voltage": 50.0}, "voltage_out_of_range"),
            ({**self.valid_rec, "voltage": 350.0}, "voltage_out_of_range"),
        ]
        for rec, expected_reason in cases:
            with self.subTest(expected=expected_reason):
                ok, reason = validate_reading(rec, now_utc=self.now)
                self.assertFalse(ok)
                self.assertEqual(reason, expected_reason)


class TestSamplingRules(unittest.TestCase):
    def test_hash_by_meter_is_deterministic_and_accurate(self) -> None:
        meters = [f"MTR-{i:05d}" for i in range(1, 2001)]
        first = [m for m in meters if hash_meter_selected(m, sample_rate=0.10)]
        second = [m for m in meters if hash_meter_selected(m, sample_rate=0.10)]
        self.assertEqual(first, second)
        ratio = len(first) / len(meters)
        self.assertGreater(ratio, 0.07)
        self.assertLess(ratio, 0.13)

    def test_hash_by_meter_boundary_rates(self) -> None:
        self.assertFalse(hash_meter_selected("MTR-00001", sample_rate=0.0))
        self.assertTrue(hash_meter_selected("MTR-00001", sample_rate=1.0))

    def test_reservoir_sampler_size_and_reproducibility(self) -> None:
        s1 = ReservoirSampler(k=25, seed=7)
        s2 = ReservoirSampler(k=25, seed=7)
        items = list(range(500))
        s1.add_many(items)
        s2.add_many(items)
        self.assertEqual(len(s1.sample), 25)
        self.assertEqual(s1.seen_count, 500)
        self.assertEqual(s1.sample, s2.sample)
        self.assertEqual(len(set(s1.sample)), 25)


class TestAnomalyRules(unittest.TestCase):
    def test_zero_std_guard_returns_none(self) -> None:
        self.assertIsNone(compute_zscore(5.0, 2.0, 0.0))
        mean, std = rolling_mean_std([2.0, 2.0, 2.0, 2.0])
        self.assertEqual(mean, 2.0)
        self.assertEqual(std, 0.0)

    def test_normal_reading_emits_no_alerts(self) -> None:
        alerts = classify_anomaly(
            kwh=1.8,
            voltage=235.0,
            expected_kwh=1.7,
            expected_std=0.4,
            contract_capacity_kw=10.0,
        )
        self.assertEqual(alerts, [])

    def test_spike_drop_voltage_and_capacity_alerts(self) -> None:
        spike = classify_anomaly(kwh=6.5, voltage=235.0, expected_kwh=1.5, expected_std=0.5)
        self.assertEqual([a["anomaly_type"] for a in spike], ["consumption_spike"])
        self.assertEqual(spike[0]["severity"], "high")

        drop = classify_anomaly(kwh=0.001, voltage=235.0, expected_kwh=1.5, expected_std=0.5)
        self.assertEqual([a["anomaly_type"] for a in drop], ["sudden_zero_drop"])

        sag = classify_anomaly(kwh=1.5, voltage=190.0, expected_kwh=1.5, expected_std=0.5)
        self.assertEqual([a["anomaly_type"] for a in sag], ["voltage_sag"])
        self.assertEqual(sag[0]["severity"], "high")

        swell = classify_anomaly(kwh=1.5, voltage=260.0, expected_kwh=1.5, expected_std=0.5)
        self.assertEqual([a["anomaly_type"] for a in swell], ["voltage_swell"])
        self.assertEqual(swell[0]["severity"], "medium")

        cap = classify_anomaly(
            kwh=15.0,
            voltage=235.0,
            expected_kwh=14.0,
            expected_std=5.0,
            contract_capacity_kw=10.0,
            interval_minutes=60.0,
        )
        self.assertEqual([a["anomaly_type"] for a in cap], ["capacity_exceeded"])


class TestProfileDerivationAndHarness(unittest.TestCase):
    def test_default_profile_and_baseline_rows(self) -> None:
        prof = build_default_profiles()
        rows = build_profile_baseline_rows(prof)
        self.assertEqual(len(rows), 72)  # 3 customer types x 24 hours
        self.assertTrue(all(r["profile_expected_kwh"] > 0 for r in rows))

    def test_derive_from_uci_and_london_files(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)

            uci_file = tmp_path / "household_power_consumption.txt"
            uci_file.write_text(
                "Date;Time;Global_active_power;Global_reactive_power;Voltage;Global_intensity;Sub1;Sub2;Sub3\n"
                "16/12/2006;19:00:00;2.400;0.100;239.500;10.0;0;0;17\n"
                "16/12/2006;19:01:00;2.600;0.100;240.500;10.5;0;0;17\n"
                "16/12/2006;19:02:00;?;?;?;?;?;?;?\n",
                encoding="utf-8",
            )
            uci_prof = derive_from_uci_file(uci_file)
            self.assertEqual(uci_prof["reference_dataset"]["rows_analyzed"], 2)
            self.assertAlmostEqual(uci_prof["customer_profiles"]["residential"]["hourly_kwh_mean"][19], 2.5, places=3)
            self.assertAlmostEqual(uci_prof["voltage"]["mean"], 240.0, places=2)

            london_file = tmp_path / "london_halfhourly.csv"
            london_file.write_text(
                "LCLid,tstp,energy(kWh/hh)\n"
                "MAC000002,2012-10-12 08:00:00.0000000,0.60\n"
                "MAC000002,2012-10-12 08:30:00.0000000,0.80\n"
                "MAC000002,2012-10-12 09:00:00.0000000,Null\n",
                encoding="utf-8",
            )
            lon_prof = derive_from_london_file(london_file)
            self.assertEqual(lon_prof["reference_dataset"]["rows_analyzed"], 2)
            # Half-hour energy doubled to hourly equivalent: mean(1.2, 1.6) == 1.4
            self.assertAlmostEqual(lon_prof["customer_profiles"]["residential"]["hourly_kwh_mean"][8], 1.4, places=3)

    def test_metadata_and_mock_stream_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            meta_csv = Path(tmp) / "meters_metadata.csv"
            count = generate_meter_metadata(meta_csv, num_meters=50, seed=42)
            self.assertEqual(count, 50)
            with meta_csv.open("r", encoding="utf-8", newline="") as fh:
                meters = list(csv.DictReader(fh))
            self.assertEqual(len(meters), 50)

            profiles = build_default_profiles()
            lines, stats = generate_batch_lines(
                meters=meters,
                profiles=profiles,
                event_time=datetime(2026, 11, 20, 19, 0, tzinfo=timezone.utc),
                rng=random.Random(1),
                invalid_rate=0.10,
                anomaly_rate=0.15,
                late_rate=0.10,
            )
            self.assertEqual(len(lines), 50)
            self.assertGreater(stats["valid"], 0)
            self.assertGreater(stats["invalid"], 0)


class TestBenchmarkAnalysis(unittest.TestCase):
    def test_median_aggregation_and_chart_generation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            bench_csv = tmp_path / "benchmarks.csv"
            bench_csv.write_text(
                "scenario,num_meters,partitions,workers,repeat,throughput_msg_s,e2e_latency_ms,consumer_lag,cpu_pct,mem_mb\n"
                "S1_1k,1000,3,1,1,980,410,10,35,1800\n"
                "S1_1k,1000,3,1,2,1020,390,5,36,1820\n"
                "S1_1k,1000,3,1,3,1000,400,8,34,1810\n"
                "S5_10k,10000,6,2,1,7800,6200,2500,91,6400\n"
                "S5_10k,10000,6,2,2,8100,5900,2200,89,6300\n"
                "S5_10k,10000,6,2,3,8000,6000,2400,90,6350\n",
                encoding="utf-8",
            )
            rows = load_benchmark_csv(bench_csv)
            summaries = summarize_benchmarks(rows)
            self.assertEqual(len(summaries), 2)
            self.assertEqual(summaries[0]["median_throughput_msg_s"], 1000.0)
            self.assertEqual(summaries[0]["bottleneck_flags"], ["healthy"])
            self.assertIn("growing_consumer_lag", summaries[1]["bottleneck_flags"])
            self.assertIn("cpu_saturated", summaries[1]["bottleneck_flags"])

            md = render_markdown_table(summaries)
            self.assertIn("| S1_1k |", md)
            charts = save_charts(summaries, tmp_path / "charts")
            self.assertEqual(len(charts), 2)
            for p in charts:
                self.assertTrue(p.exists() and p.stat().st_size > 0)


if __name__ == "__main__":
    unittest.main()
