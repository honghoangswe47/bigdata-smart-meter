"""WBS 2.6.2: PySpark Structured Streaming & DataFrame functional test suite.

Covers every Member B pipeline stage (2.4.1 -> 2.4.5) plus an end-to-end
Structured Streaming micro-batch file -> Parquet integration test.
Run inside Docker:
  docker compose -f docker/docker-compose.member-b.yml run --rm spark-dev pytest -v
"""

from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path

HAS_PYSPARK = importlib.util.find_spec("pyspark") is not None


@unittest.skipUnless(HAS_PYSPARK, "PySpark not installed in current Python; run via Docker spark-dev.")
class TestSparkFunctional(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from pyspark.sql import SparkSession

        cls.spark = (
            SparkSession.builder.appName("smart-meter-functional-tests")
            .master("local[2]")
            .config("spark.sql.shuffle.partitions", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.ansi.enabled", "false")
            .config("spark.ui.enabled", "false")
            .getOrCreate()
        )
        cls.spark.sparkContext.setLogLevel("ERROR")

    @classmethod
    def tearDownClass(cls) -> None:
        cls.spark.stop()

    def test_2_4_1_ingest_parse_and_filter(self) -> None:
        from src.spark_jobs.ingest_filter import parse_and_validate

        raw_lines = [
            json.dumps({"meter_id": "MTR-00001", "timestamp": "2026-11-20T19:00:00Z", "kWh": 1.8, "voltage": 238.0, "district": "D1"}),
            json.dumps({"meter_id": "MTR-00002", "timestamp": "2026-11-20T19:01:00Z", "kwh": 2.2, "voltage": 240.0, "district": "D2"}),
            '{"meter_id": "BROKEN"',  # malformed_json
            json.dumps({"meter_id": "", "timestamp": "2026-11-20T19:01:00Z", "kWh": 1.0, "voltage": 230.0, "district": "D1"}),
            json.dumps({"meter_id": "MTR-00003", "timestamp": "2026-11-20T19:01:00Z", "kWh": -5.0, "voltage": 230.0, "district": "D1"}),
            json.dumps({"meter_id": "MTR-00004", "timestamp": "2026-11-20T19:01:00Z", "kWh": 1.5, "voltage": 500.0, "district": "D1"}),
            json.dumps({"meter_id": "MTR-00005", "timestamp": "not-a-ts", "kWh": 1.5, "voltage": 230.0, "district": "D1"}),
        ]
        raw_df = self.spark.createDataFrame([(line,) for line in raw_lines], ["raw_value"])
        valid_df, invalid_df = parse_and_validate(raw_df, enforce_future_check=False)

        valid_rows = {r["meter_id"]: r for r in valid_df.collect()}
        self.assertEqual(set(valid_rows.keys()), {"MTR-00001", "MTR-00002"})
        self.assertAlmostEqual(valid_rows["MTR-00002"]["kwh"], 2.2)

        reasons = sorted(r["invalid_reason"] for r in invalid_df.collect())
        self.assertEqual(
            reasons,
            [
                "invalid_timestamp",
                "kwh_out_of_range",
                "malformed_json",
                "missing_meter_id",
                "voltage_out_of_range",
            ],
        )

    def test_2_4_2_hash_by_meter_and_reservoir_sampling(self) -> None:
        from src.spark_jobs.sampling import sample_hash_by_meter, sample_reservoir_batch

        rows = [
            (f"MTR-{m:05d}", float(r), 235.0, "D1")
            for m in range(1, 201)
            for r in range(3)
        ]
        df = self.spark.createDataFrame(rows, ["meter_id", "kwh", "voltage", "district"])

        s1 = sample_hash_by_meter(df, sample_rate=0.20)
        s2 = sample_hash_by_meter(df, sample_rate=0.20)
        m1 = sorted(r["meter_id"] for r in s1.select("meter_id").distinct().collect())
        m2 = sorted(r["meter_id"] for r in s2.select("meter_id").distinct().collect())
        self.assertEqual(m1, m2)
        self.assertGreater(len(m1), 0)
        # Every selected meter must retain all 3 of its readings
        self.assertEqual(s1.count(), len(m1) * 3)

        res = sample_reservoir_batch(df, k=40, seed=42)
        self.assertEqual(res.count(), 40)

    def test_2_4_4_stream_static_enrichment(self) -> None:
        from src.common.schemas import get_metadata_schema
        from src.spark_jobs.enrichment import enrich_with_metadata

        readings = self.spark.createDataFrame(
            [
                ("MTR-00001", 1.5, 235.0, "D1"),
                ("MTR-99999", 2.0, 236.0, "D6"),
            ],
            ["meter_id", "kwh", "voltage", "district"],
        )
        metadata = self.spark.createDataFrame(
            [("MTR-00001", "D1", "commercial", 50.0, "C1_TOU")],
            schema=get_metadata_schema(),
        )

        enriched = {r["meter_id"]: r for r in enrich_with_metadata(readings, metadata).collect()}
        self.assertTrue(enriched["MTR-00001"]["metadata_matched"])
        self.assertEqual(enriched["MTR-00001"]["customer_type"], "commercial")
        self.assertEqual(enriched["MTR-00001"]["contract_capacity_kw"], 50.0)

        self.assertFalse(enriched["MTR-99999"]["metadata_matched"])
        self.assertEqual(enriched["MTR-99999"]["customer_type"], "unknown")
        self.assertEqual(enriched["MTR-99999"]["district"], "D6")

    def test_2_4_3_windowed_aggregates(self) -> None:
        from src.spark_jobs.windowed_aggregates import (
            compute_district_window_aggregates,
            compute_meter_window_aggregates,
        )

        t0 = datetime(2026, 11, 20, 19, 0, 0, tzinfo=timezone.utc)
        rows = [
            ("MTR-00001", t0 + timedelta(minutes=1), 1.0, 230.0, "D1", "residential"),
            ("MTR-00001", t0 + timedelta(minutes=3), 3.0, 234.0, "D1", "residential"),
            ("MTR-00002", t0 + timedelta(minutes=2), 2.0, 232.0, "D1", "commercial"),
            ("MTR-00003", t0 + timedelta(minutes=6), 5.0, 240.0, "D2", "industrial"),
        ]
        df = self.spark.createDataFrame(
            rows, ["meter_id", "event_time", "kwh", "voltage", "district", "customer_type"]
        )

        m_agg = {
            (r["meter_id"], r["window_start"].minute): r
            for r in compute_meter_window_aggregates(df, window_duration="5 minutes").collect()
        }
        self.assertAlmostEqual(m_agg[("MTR-00001", 0)]["total_kwh"], 4.0)
        self.assertEqual(m_agg[("MTR-00001", 0)]["reading_count"], 2)

        d_agg = {
            (r["district"], r["window_start"].minute): r
            for r in compute_district_window_aggregates(df, window_duration="5 minutes").collect()
        }
        self.assertAlmostEqual(d_agg[("D1", 0)]["total_kwh"], 6.0)
        self.assertEqual(d_agg[("D1", 0)]["active_meters"], 2)
        self.assertEqual(d_agg[("D1", 0)]["reading_count"], 3)
        self.assertAlmostEqual(d_agg[("D2", 5)]["total_kwh"], 5.0)

    def test_2_4_5_rolling_and_profile_anomaly_detection(self) -> None:
        from src.common.schemas import build_profile_baseline_rows, get_profile_baseline_schema
        from src.profiles.derive_profiles import build_default_profiles
        from src.spark_jobs.anomaly_detection import (
            detect_anomalies_rolling_batch,
            detect_anomalies_streaming,
        )

        profiles_df = self.spark.createDataFrame(
            build_profile_baseline_rows(build_default_profiles()),
            schema=get_profile_baseline_schema(),
        )
        t0 = datetime(2026, 11, 20, 19, 0, 0, tzinfo=timezone.utc)

        # 6 normal readings for MTR-00001 followed by a clear rolling-z-score spike
        rows = [
            ("MTR-00001", t0 + timedelta(minutes=i), 1.5 + (0.05 * (i % 3)), 238.0, "D1", "residential", 10.0, 19)
            for i in range(6)
        ]
        rows.append(("MTR-00001", t0 + timedelta(minutes=7), 8.5, 238.0, "D1", "residential", 10.0, 19))
        # Cold-start meter with voltage sag + sudden zero drop
        rows.append(("MTR-00002", t0 + timedelta(minutes=1), 0.001, 188.0, "D2", "residential", 10.0, 19))
        # Normal cold-start meter (should trigger 0 alerts)
        rows.append(("MTR-00003", t0 + timedelta(minutes=1), 1.75, 240.0, "D3", "residential", 10.0, 19))

        df = self.spark.createDataFrame(
            rows,
            ["meter_id", "event_time", "kwh", "voltage", "district", "customer_type", "contract_capacity_kw", "hour_of_day"],
        )

        rolling_alerts = detect_anomalies_rolling_batch(df, profile_baseline_df=profiles_df, min_rolling_samples=4).collect()
        by_meter = {}
        for r in rolling_alerts:
            by_meter.setdefault(r["meter_id"], []).append((r["anomaly_type"], r["baseline_source"]))

        self.assertIn(("consumption_spike", "rolling_meter"), by_meter.get("MTR-00001", []))
        m2_types = {t for t, _ in by_meter.get("MTR-00002", [])}
        self.assertEqual(m2_types, {"voltage_sag", "sudden_zero_drop"})
        self.assertNotIn("MTR-00003", by_meter)

        profile_alerts = detect_anomalies_streaming(df, profile_baseline_df=profiles_df).collect()
        self.assertTrue(any(r["meter_id"] == "MTR-00001" and r["anomaly_type"] == "consumption_spike" for r in profile_alerts))

    def test_end_to_end_structured_streaming_file_to_parquet(self) -> None:
        import random

        from src.common.schemas import (
            INDEX_ANOMALY_ALERTS,
            INDEX_DISTRICT_WINDOWS,
            INDEX_ENRICHED_READINGS,
            INDEX_INVALID_READINGS,
            INDEX_METER_WINDOWS,
            INDEX_SAMPLED_READINGS,
        )
        from src.harness.mock_stream_generator import generate_batch_lines, load_meters
        from src.profiles.derive_profiles import build_default_profiles, generate_meter_metadata
        from src.spark_jobs.config import PipelineConfig
        from src.spark_jobs.pipeline import run_pipeline

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            profiles = build_default_profiles()
            prof_path = tmp_path / "load_profiles.json"
            prof_path.write_text(json.dumps(profiles), encoding="utf-8")

            meta_path = tmp_path / "meters_metadata.csv"
            generate_meter_metadata(meta_path, num_meters=40, seed=42)
            meters = load_meters(meta_path)

            in_dir = tmp_path / "in_stream"
            in_dir.mkdir()
            rng = random.Random(7)
            t0 = datetime(2026, 11, 20, 19, 0, tzinfo=timezone.utc)
            # Batch 2 at +8 min advances the 2-min watermark past 19:05 to flush [19:00, 19:05) windows
            for idx, offset_min in enumerate((0, 1, 8)):
                lines, _ = generate_batch_lines(
                    meters, profiles, t0 + timedelta(minutes=offset_min), rng,
                    invalid_rate=0.10, anomaly_rate=0.15, late_rate=0.0,
                )
                (in_dir / f"batch_{idx:02d}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")

            out_dir = tmp_path / "out"
            chk_dir = tmp_path / "chk"
            cfg = PipelineConfig(
                master="local[2]",
                shuffle_partitions=2,
                source_mode="file",
                input_dir=str(in_dir),
                max_files_per_trigger=1,
                metadata_path=str(meta_path),
                profiles_path=str(prof_path),
                sink_mode="parquet",
                output_dir=str(out_dir),
                checkpoint_dir=str(chk_dir),
                sample_rate=0.25,
                run_once=True,
            )

            run_pipeline(cfg, anomaly_mode="rolling", spark=self.spark)

            for dataset in (
                INDEX_ENRICHED_READINGS,
                INDEX_INVALID_READINGS,
                INDEX_SAMPLED_READINGS,
                INDEX_METER_WINDOWS,
                INDEX_DISTRICT_WINDOWS,
                INDEX_ANOMALY_ALERTS,
            ):
                with self.subTest(dataset=dataset):
                    self.assertGreater(self.spark.read.parquet(str(out_dir / dataset)).count(), 0)

    # ---- helpers for file-stream runs -------------------------------------------------

    def _run_file_pipeline(self, tmp_path: Path, batches: list[list[str]], **cfg_overrides):
        """Write one JSONL file per micro-batch and run the pipeline once (availableNow)."""
        from src.profiles.derive_profiles import build_default_profiles, generate_meter_metadata
        from src.spark_jobs.config import PipelineConfig
        from src.spark_jobs.pipeline import run_pipeline

        prof_path = tmp_path / "load_profiles.json"
        prof_path.write_text(json.dumps(build_default_profiles()), encoding="utf-8")
        meta_path = tmp_path / "meters_metadata.csv"
        generate_meter_metadata(meta_path, num_meters=cfg_overrides.pop("num_meta", 200), seed=42)
        in_dir = tmp_path / "in"
        in_dir.mkdir()
        for idx, lines in enumerate(batches):
            (in_dir / f"batch_{idx:03d}.jsonl").write_text("\n".join(lines) + "\n", encoding="utf-8")
        anomaly_mode = cfg_overrides.pop("anomaly_mode", "rolling")
        cfg = PipelineConfig(
            master="local[2]",
            shuffle_partitions=2,
            source_mode="file",
            input_dir=str(in_dir),
            max_files_per_trigger=1,
            metadata_path=str(meta_path),
            profiles_path=str(prof_path),
            sink_mode="parquet",
            output_dir=str(tmp_path / "out"),
            checkpoint_dir=str(tmp_path / "chk"),
            run_once=True,
            **cfg_overrides,
        )
        run_pipeline(cfg, anomaly_mode=anomaly_mode, spark=self.spark)
        return tmp_path / "out"

    @staticmethod
    def _reading(meter: str, ts: str, kwh: float, voltage: float = 240.0, district: str = "D1") -> str:
        return json.dumps({"meter_id": meter, "timestamp": ts, "kWh": kwh, "voltage": voltage, "district": district})

    # ---- C2: kafka_timestamp -------------------------------------------------------------

    def test_c2_kafka_timestamp_column_passthrough(self) -> None:
        from src.spark_jobs.ingest_filter import parse_and_validate

        sent = datetime(2026, 11, 20, 19, 0, 1)
        raw_df = self.spark.createDataFrame(
            [(self._reading("MTR-00001", "2026-11-20T19:00:00Z", 0.02), sent), ('{"broken"', sent)],
            "raw_value string, kafka_timestamp timestamp",
        )
        valid_df, invalid_df = parse_and_validate(raw_df)
        self.assertIn("kafka_timestamp", valid_df.columns)
        self.assertIn("kafka_timestamp", invalid_df.columns)
        self.assertEqual(valid_df.collect()[0]["kafka_timestamp"], sent)
        self.assertEqual(invalid_df.collect()[0]["kafka_timestamp"], sent)

        # File source / tests without the column: present and null
        valid_nokafka, _ = parse_and_validate(
            self.spark.createDataFrame([(self._reading("MTR-00001", "2026-11-20T19:00:00Z", 0.02),)], ["raw_value"])
        )
        self.assertIsNone(valid_nokafka.collect()[0]["kafka_timestamp"])
        self.assertEqual(dict(valid_nokafka.dtypes)["kafka_timestamp"], "timestamp")

    # ---- FT-05: late events beyond the watermark -------------------------------------------

    def test_ft05_late_events_dropped_after_watermark_in_streaming(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            batches = [
                [self._reading("MTR-00001", "2026-11-20T19:00:00Z", 1.0), self._reading("MTR-00001", "2026-11-20T19:02:00Z", 2.0)],
                # Advances the watermark to 19:08 - 2 min = 19:06, closing [19:00, 19:05)
                [self._reading("MTR-00001", "2026-11-20T19:08:00Z", 4.0)],
                # 19:03 is behind the watermark: must be dropped, not added to [19:00, 19:05)
                [self._reading("MTR-00001", "2026-11-20T19:03:00Z", 100.0), self._reading("MTR-00001", "2026-11-20T19:20:00Z", 1.0)],
            ]
            out = self._run_file_pipeline(
                Path(tmp), batches, outputs=("meter_windows",), interval_seconds=60.0
            )
            rows = self.spark.read.parquet(str(out / "meter-window-aggregates")).collect()
            first = [r for r in rows if r["window_start"] == datetime(2026, 11, 20, 19, 0)]
            self.assertEqual(len(first), 1)
            self.assertAlmostEqual(first[0]["total_kwh"], 3.0)
            self.assertEqual(first[0]["reading_count"], 2)
            # --outputs: only the selected dataset was written
            self.assertEqual(sorted(p.name for p in out.iterdir()), ["meter-window-aggregates"])

    # ---- FT-06: false positives on a normal-only stream ----------------------------------

    def test_ft06_low_false_positive_rate_on_normal_stream(self) -> None:
        import random

        from src.harness.mock_stream_generator import generate_batch_lines, load_meters
        from src.profiles.derive_profiles import build_default_profiles, generate_meter_metadata

        with tempfile.TemporaryDirectory() as tmp:
            tmp_path = Path(tmp)
            meta = tmp_path / "meta_gen.csv"
            generate_meter_metadata(meta, num_meters=150, seed=42)
            meters = load_meters(meta)
            profiles = build_default_profiles()
            rng = random.Random(11)
            t0 = datetime(2026, 11, 20, 19, 0, tzinfo=timezone.utc)
            batches = [
                generate_batch_lines(
                    meters, profiles, t0 + timedelta(minutes=i), rng,
                    invalid_rate=0.0, anomaly_rate=0.0, late_rate=0.0, interval_seconds=60,
                )[0]
                for i in range(14)
            ]
            readings = sum(len(b) for b in batches)
            out = self._run_file_pipeline(
                tmp_path, batches, num_meta=150, outputs=("anomalies",), interval_seconds=60.0
            )
            alerts_dir = out / "meter-anomaly-alerts"
            alerts = self.spark.read.parquet(str(alerts_dir)).collect() if alerts_dir.exists() else []
            missing_dir = out / "meter-anomaly-alerts-missing"
            missing = (
                self.spark.read.parquet(str(missing_dir)).count()
                if missing_dir.exists() and any(missing_dir.glob("*.parquet"))
                else 0
            )
            # Stated bound (docs/test_plan.md FT-06): < 1 % of normal readings raise any alert,
            # and a complete stream raises no missing-readings alert.
            self.assertLess(len(alerts) / readings, 0.01, f"{len(alerts)} alerts on {readings} normal readings")
            self.assertEqual(missing, 0)

    # ---- Missing readings (WBS scope) --------------------------------------------------------

    def test_missing_readings_detection(self) -> None:
        from src.spark_jobs.anomaly_detection import detect_missing_readings

        t0 = datetime(2026, 11, 20, 19, 0)
        rows = []
        for minute in range(5):
            rows.append(("MTR-00001", t0 + timedelta(minutes=minute), 0.02, 240.0, "D1", "residential"))
            if minute != 2:  # gap in the middle -> alert
                rows.append(("MTR-00002", t0 + timedelta(minutes=minute), 0.02, 240.0, "D1", "residential"))
            if minute >= 2:  # meter starts mid-window -> partial window, not judged
                rows.append(("MTR-00003", t0 + timedelta(minutes=minute), 0.02, 240.0, "D2", "commercial"))
        df = self.spark.createDataFrame(rows, ["meter_id", "event_time", "kwh", "voltage", "district", "customer_type"])

        alerts = detect_missing_readings(df, interval_seconds=60, window_duration="5 minutes").collect()
        self.assertEqual([a["meter_id"] for a in alerts], ["MTR-00002"])
        self.assertEqual(alerts[0]["anomaly_type"], "missing_readings")
        self.assertEqual(alerts[0]["reason"], "4 of 5 expected readings in window")
        self.assertEqual(alerts[0]["event_time"], t0)
        self.assertIn("kafka_timestamp", alerts[0].asDict())

        # Hourly readings in a 5-minute window: nothing to judge, no alerts
        self.assertEqual(detect_missing_readings(df, interval_seconds=3600, window_duration="5 minutes").count(), 0)


if __name__ == "__main__":
    unittest.main()
