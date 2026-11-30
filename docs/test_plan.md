# WBS 2.6.1 — Test Plan (Functional & Performance)

## 1. Functional Tests (Owner: Member B — WBS 2.6.2)
Automated in `tests/test_logic_unit.py` (pure Python) and `tests/test_spark_functional.py` (PySpark Structured Streaming).
Run all of them with `docker compose run --rm spark-test` (Spark 3.5.9 image, local mode).

| ID | Stage | Test Scenario | Pass Criteria |
|---|---|---|---|
| FT-01 | 2.1.3 Profiles | Parse UCI-format rows & London-format rows; build default profiles | 24 finite hourly means & stds per customer type; metadata CSV matches `num_meters` |
| FT-02 | 2.4.1 Filter | Inject malformed JSON, blank `meter_id`, negative `kWh`, `kWh > 500`, `voltage = 999`, corrupt timestamp | Valid rows pass cleanly; every invalid row lands in `invalid_df` with exact `invalid_reason` |
| FT-03 | 2.4.2 Sampling | Hash-by-meter (10% & 20%) + Reservoir (`k=50`) | Hash-by-meter is 100% deterministic across runs, keeps all readings for selected meters; Reservoir returns exact size `min(k, N)` |
| FT-04 | 2.4.4 Join | Stream-static join with matched + unmatched meters | Matched rows inherit `customer_type`, `contract_capacity_kw`, `tariff_group`, `metadata_matched=True`; unmatched keep Kafka `district`, `customer_type="unknown"`, `metadata_matched=False` |
| FT-05 | 2.4.3 Windows | Tumbling 5-min windows with 2-min watermark + late events | Per-meter & per-district `total_kwh`, `avg_kwh`, `active_meters` match exact manual totals; in streaming mode a reading older than the watermark is not added to a closed window |
| FT-06 | 2.4.5 Anomalies | Inject consumption spike (>3 sigma), sudden zero drop, voltage sag (<207V), voltage swell (>253V), capacity exceedance, missing readings; separately, a normal-only stream (150 meters × 14 readings) | Every injected anomaly triggers the expected `anomaly_type` & `severity`; on the normal-only stream < 1 % of readings raise an alert and no `missing_readings` alert fires. Precision/recall against ground truth are reported in `docs/test_results.md` |
| FT-07 | End-to-end | Local file-stream mock harness -> Parquet sinks (`--run-once`) | All output datasets materialize in Parquet without errors; `--outputs` writes only the selected datasets |

## 2. Performance Scenarios (Runs: Member A — 2.6.3; Analysis: Member B — 2.6.4)
Each scenario runs **3 repeats**; report the **median** via `python -m src.analysis.analyze_results --input-csv <file>`.
Measurement method, run procedure and CSV columns: `docs/member_a_plan.md` (section 2.6.3) and contract decision C5.

| Scenario | Virtual Meters | Kafka Partitions | Spark Workers | Target Metrics |
|---|---:|---:|---:|---|
| S1_baseline | 1,000 | 3 | 1 | Throughput (msg/s), E2E latency (ms), Consumer lag, CPU %, Mem MB |
| S2_medium_load | 5,000 | 3 | 1 | Throughput, E2E latency, Consumer lag, CPU %, Mem MB |
| S3_scale_partitions | 5,000 | 6 | 1 | Partition scaling impact |
| S4_scale_workers | 5,000 | 6 | 2 | Worker parallelism scaling impact |
| S5_high_load | 10,000 | 6 | 2 | Peak load stability & bottleneck detection |
