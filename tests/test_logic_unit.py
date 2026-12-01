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
            # S5: 8,000 of 10,000 msg/s processed; 6 s latency and 90 % CPU (of 2 x 2 cores) are fine,
            # 6,350 MB is above 90 % of 2 x 3 GB.
            self.assertEqual(summaries[1]["offered_msg_s"], 10000.0)
            self.assertEqual(summaries[1]["bottleneck_flags"], ["falls_behind", "memory_pressure"])
            # Lag is judged in seconds of data: 2,400 msgs at 10,000 msg/s is 0.2 s
            self.assertEqual(summaries[1]["behind_s"], 0.2)
            hot = summarize_benchmarks(rows, worker_cores=1, worker_memory_mb=8000)
            self.assertNotIn("memory_pressure", hot[1]["bottleneck_flags"])
            hot_cpu = [dict(r, cpu_pct=r["cpu_pct"] * 4) for r in rows]  # 360 % of 2 x 2 cores
            self.assertIn("cpu_saturated", summarize_benchmarks(hot_cpu)[1]["bottleneck_flags"])

            md = render_markdown_table(summaries)
            self.assertIn("| S1_1k |", md)
            charts = save_charts(summaries, tmp_path / "charts")
            self.assertEqual(len(charts), 2)
            for p in charts:
                self.assertTrue(p.exists() and p.stat().st_size > 0)



class TestRunBreakdown(unittest.TestCase):
    """WBS 2.6.4: per-query breakdown from a run folder (progress, lag, docker stats)."""

    def test_slow_query_shows_growing_lag(self) -> None:
        import json

        from src.analysis.run_breakdown import analyse_run, render_markdown, summarize

        with tempfile.TemporaryDirectory() as tmp:
            run = Path(tmp) / "S9_test-r1-20261201T000000Z"
            run.mkdir()
            (run / "run.log").write_text(
                "[00:01:00] measuring from 2026-12-01T00:01:00Z\n[00:02:00] measured window ends 2026-12-01T00:02:00Z\n"
            )
            (run / "metrics.json").write_text(json.dumps({"scenario": "S9_test", "repeat": 1, "num_meters": 1000,
                                                          "sim_rate_msg_s": 1000.0}))
            progress, lag, stats = [], [], []
            for i in range(0, 130, 5):  # one batch per 5 s from 00:00:00
                ts = f"2026-12-01T00:{i // 60:02d}:{i % 60:02d}.000Z"
                fast = {"0": 1000 * i}  # keeps up: processes everything up to its start
                slow = {"0": 600 * i}  # 600 of 1,000 msg/s: falls behind by 400 msg/s
                progress.append({"timestamp": ts, "query": "fast", "batch_duration_ms": 1000, "num_input_rows": 5000,
                                 "end_offsets": {"meter-readings": fast}})
                progress.append({"timestamp": ts, "query": "slow", "batch_duration_ms": 4800, "num_input_rows": 3000,
                                 "end_offsets": {"meter-readings": slow}})
                lag.append({"timestamp": f"2026-12-01T00:{(i + 2) // 60:02d}:{(i + 2) % 60:02d}+00:00",
                            "log_end": {"0": 1000 * (i + 2)}})
                stats.append({"sample_ts": 1796083200 + i, "Name": "meterstack-spark-master-1",
                              "CPUPerc": "50.0%", "MemUsage": "1GiB / 8GiB"})
            (run / "progress.jsonl").write_text("\n".join(json.dumps(r) for r in progress))
            (run / "lag.jsonl").write_text("\n".join(json.dumps(r) for r in lag))
            (run / "docker_stats.jsonl").write_text("\n".join(json.dumps(r) for r in stats))

            result = analyse_run(run)
            fast, slow = result["queries"]["fast"], result["queries"]["slow"]
            self.assertAlmostEqual(fast["keep_up"], 1.0, delta=0.02)
            self.assertAlmostEqual(slow["keep_up"], 0.6, delta=0.02)
            self.assertAlmostEqual(slow["lag_slope"], 400, delta=20)
            self.assertLess(abs(fast["lag_slope"]), 20)
            self.assertAlmostEqual(result["driver_mem_mb"], 1024.0)
            summary = summarize([result])
            self.assertEqual(summary[0]["slowest_query"], "slow")
            status = {q["query"]: q["status"] for q in summary[0]["queries"]}
            self.assertEqual(status, {"fast": "keeps up", "slow": "falls behind"})
            self.assertIn("| `slow` |", render_markdown(summary))


class TestIntervalScalingC1(unittest.TestCase):
    """Contract C1: kWh is energy per reading interval; baselines and thresholds scale with it."""

    def test_profile_baselines_scale_with_interval(self) -> None:
        profiles = build_default_profiles()
        hourly = {(r["customer_type"], r["hour_of_day"]): r for r in build_profile_baseline_rows(profiles)}
        ten_s = {
            (r["customer_type"], r["hour_of_day"]): r
            for r in build_profile_baseline_rows(profiles, interval_seconds=10)
        }
        key = ("residential", 19)
        self.assertAlmostEqual(ten_s[key]["profile_expected_kwh"], hourly[key]["profile_expected_kwh"] / 360)
        self.assertAlmostEqual(ten_s[key]["profile_expected_std"], hourly[key]["profile_expected_std"] / 360)
        with self.assertRaises(ValueError):
            build_profile_baseline_rows(profiles, interval_seconds=0)

    def test_zero_drop_and_capacity_thresholds_scale(self) -> None:
        # 1-minute interval: expected 1.2 kWh/h -> 0.02 kWh per reading
        alerts = classify_anomaly(kwh=0.0, voltage=240.0, expected_kwh=0.02, expected_std=0.004, interval_minutes=1)
        self.assertIn("sudden_zero_drop", {a["anomaly_type"] for a in alerts})
        # Same energy judged as an hourly value is a normal low reading, not a zero drop
        alerts_hourly = classify_anomaly(kwh=0.02, voltage=240.0, expected_kwh=0.02, expected_std=0.004)
        self.assertEqual(alerts_hourly, [])
        # Capacity 10 kW over 1 minute x 1.25 = 0.2083 kWh
        cap = classify_anomaly(kwh=0.25, voltage=240.0, contract_capacity_kw=10.0, interval_minutes=1)
        self.assertIn("capacity_exceeded", {a["anomaly_type"] for a in cap})

    def test_default_interval_seconds_env_precedence(self) -> None:
        from unittest import mock

        from src.spark_jobs.config import default_interval_seconds

        with mock.patch.dict("os.environ", {}, clear=True):
            self.assertEqual(default_interval_seconds(), 3600.0)
        with mock.patch.dict("os.environ", {"READING_INTERVAL_MINUTES": "15"}, clear=True):
            self.assertEqual(default_interval_seconds(), 900.0)
        with mock.patch.dict(
            "os.environ", {"READING_INTERVAL_SECONDS": "10", "READING_INTERVAL_MINUTES": "15"}, clear=True
        ):
            self.assertEqual(default_interval_seconds(), 10.0)

    def test_window_math_helpers(self) -> None:
        from src.common.rules import (
            expected_readings_per_window,
            missing_readings_tolerance,
            parse_duration_seconds,
        )

        self.assertEqual(parse_duration_seconds("5 minutes"), 300.0)
        self.assertEqual(parse_duration_seconds("30 seconds"), 30.0)
        self.assertEqual(expected_readings_per_window(300, 60), 5)
        self.assertEqual(expected_readings_per_window(300, 3600), 0)
        self.assertEqual(missing_readings_tolerance(5), 0)
        self.assertEqual(missing_readings_tolerance(30), 3)
        with self.assertRaises(ValueError):
            parse_duration_seconds("soon")

    def test_mock_generator_interval_energy_and_labels(self) -> None:
        meters = [{"meter_id": f"MTR-{i:05d}", "district": "D1", "customer_type": "residential"} for i in range(1, 401)]
        profiles = build_default_profiles()
        labels: list[dict[str, str]] = []
        lines, stats = generate_batch_lines(
            meters, profiles, datetime(2026, 11, 20, 19, 0, tzinfo=timezone.utc), random.Random(3),
            invalid_rate=0.0, anomaly_rate=0.0, late_rate=0.0, interval_seconds=60, missing_rate=0.05, labels=labels,
        )
        self.assertEqual(len(lines) + stats["missing_injected"], 400)
        self.assertEqual(sum(1 for l in labels if l["kind"] == "missing"), stats["missing_injected"])
        self.assertGreater(stats["missing_injected"], 0)
        mean_kwh = sum(json.loads(l)["kWh"] for l in lines) / len(lines)
        hourly_mean = profiles["customer_profiles"]["residential"]["hourly_kwh_mean"][19]
        self.assertAlmostEqual(mean_kwh, hourly_mean / 60, delta=hourly_mean / 60 * 0.15)


class TestOutputsSelection(unittest.TestCase):
    def test_parse_outputs(self) -> None:
        from src.common.schemas import ALL_OUTPUTS, parse_outputs

        self.assertEqual(parse_outputs("all"), ALL_OUTPUTS)
        self.assertEqual(parse_outputs(None), ALL_OUTPUTS)
        self.assertEqual(parse_outputs("enriched, anomalies,enriched"), ("enriched", "anomalies"))
        with self.assertRaises(ValueError):
            parse_outputs("enriched,bogus")


class TestAccuracyTools(unittest.TestCase):
    def test_anomaly_accuracy_matching(self) -> None:
        from src.analysis.anomaly_accuracy import evaluate

        labels = [
            {"meter_id": "M1", "event_time": "2026-11-20T19:01:00Z", "kind": "spike"},
            {"meter_id": "M2", "event_time": "2026-11-20T19:02:00Z", "kind": "voltage_sag"},
            {"meter_id": "M3", "event_time": "2026-11-20T19:03:00Z", "kind": "missing"},
            {"meter_id": "M4", "event_time": "2026-11-20T19:07:00Z", "kind": "missing"},
        ]
        alerts = [
            {"meter_id": "M1", "event_time": "2026-11-20T19:01:00Z", "anomaly_type": "consumption_spike"},
            {"meter_id": "M9", "event_time": "2026-11-20T19:01:00Z", "anomaly_type": "consumption_spike"},
            {"meter_id": "M2", "event_time": "2026-11-20T19:02:00Z", "anomaly_type": "voltage_sag"},
            {"meter_id": "M3", "event_time": "2026-11-20T19:00:00Z", "anomaly_type": "missing_readings"},
        ]
        rows = {r["kind"]: r for r in evaluate(alerts, labels, window_minutes=5)}
        self.assertEqual(rows["spike"]["precision"], 0.5)
        self.assertEqual(rows["spike"]["recall"], 1.0)
        self.assertEqual(rows["missing"]["recall"], 0.5)
        self.assertEqual(rows["missing"]["precision"], 1.0)
        closed = {r["kind"]: r for r in evaluate(alerts, labels, window_minutes=5, until="2026-11-20T19:05:00Z")}
        self.assertEqual(closed["missing"]["recall"], 1.0)

    def test_anomaly_accuracy_reads_simulator_labels_and_outages(self) -> None:
        from src.analysis.anomaly_accuracy import evaluate

        labels = [{"meter_id": "M1", "event_time": "2026-11-20T19:01:00Z", "kind": "missing_reading"},
                  {"meter_id": "M2", "event_time": "2026-11-20T19:01:00Z", "kind": "invalid:bad_ts"}]
        # M3: one outage 19:04:00-19:05:50 (12 intervals of 10 s); M4: two outages
        labels += [{"meter_id": "M3", "event_time": f"2026-11-20T19:{4 + s // 60:02d}:{s % 60:02d}Z", "kind": "outage"}
                   for s in range(0, 120, 10)]
        labels += [{"meter_id": "M4", "event_time": f"2026-11-20T19:0{m}:00Z", "kind": "outage"} for m in (1, 8)]
        alerts = [
            {"meter_id": "M1", "event_time": "2026-11-20T19:00:00Z", "anomaly_type": "missing_readings"},
            {"meter_id": "M2", "event_time": "2026-11-20T19:00:00Z", "anomaly_type": "missing_readings"},
            {"meter_id": "M3", "event_time": "2026-11-20T19:05:00Z", "anomaly_type": "missing_readings"},
            {"meter_id": "M4", "event_time": "2026-11-20T19:00:00Z", "anomaly_type": "missing_readings"},
        ]
        rows = {r["kind"]: r for r in evaluate(alerts, labels, window_minutes=5)}
        self.assertEqual(rows["missing"]["recall"], 1.0)
        self.assertEqual(rows["missing"]["precision"], 1.0)  # every alert is explained
        self.assertEqual(rows["outage"]["injected"], 14)
        self.assertEqual(rows["outage"]["detected"], 7)  # M3's 19:05+ half and M4's 19:01
        self.assertEqual(rows["outage (events)"]["injected"], 3)
        self.assertEqual(rows["outage (events)"]["detected"], 2)

    def test_sampling_accuracy_math(self) -> None:
        from src.analysis.sampling_accuracy import sampling_errors, summarize

        full = {("w0", "D1"): 100.0, ("w0", "D2"): 50.0}
        sampled = {("w0", "D1"): 11.0, ("w0", "D2"): 4.0}
        rows = {r["district"]: r for r in sampling_errors(full, sampled, sample_rate=0.1)}
        self.assertAlmostEqual(rows["D1"]["error_pct"], 10.0)
        self.assertAlmostEqual(rows["D2"]["error_pct"], -20.0)
        summary = summarize(list(rows.values()), 0.1)
        self.assertAlmostEqual(summary["fleet_error_pct"], 0.0)
        self.assertAlmostEqual(summary["mean_abs_error_pct"], 15.0)
        with self.assertRaises(ValueError):
            sampling_errors(full, sampled, sample_rate=0.0)


if __name__ == "__main__":
    unittest.main()
