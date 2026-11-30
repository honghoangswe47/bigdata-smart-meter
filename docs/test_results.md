# WBS 2.6.2 — Functional test results

Run on 30/11/2026 with `docker compose run --rm spark-test` on the stack image `meterstack/spark`
(Apache Spark 3.5.9, Python 3.10.12, pytest 9.2.0, local mode `local[2]`).
JUnit report: [`docs/test_reports/junit.xml`](test_reports/junit.xml).

**Result: 31 tests passed, 0 failed, 0 skipped** (21 pure-Python unit tests, 10 PySpark functional tests; plus 17 subtests, which the JUnit file counts separately).

## Results by test-plan ID

| FT-ID | Stage | Test(s) | Result |
|---|---|---|---|
| FT-01 | 2.1.3 Profiles | `TestProfileDerivationAndHarness` (3 tests), `test_profile_baselines_scale_with_interval`, `test_mock_generator_interval_energy_and_labels` | ✅ Pass |
| FT-02 | 2.4.1 Filter | `TestValidationRules` (3), `test_2_4_1_ingest_parse_and_filter`, `test_c2_kafka_timestamp_column_passthrough` | ✅ Pass |
| FT-03 | 2.4.2 Sampling | `TestSamplingRules` (3), `test_2_4_2_hash_by_meter_and_reservoir_sampling`, `test_sampling_accuracy_math` | ✅ Pass |
| FT-04 | 2.4.4 Join | `test_2_4_4_stream_static_enrichment` | ✅ Pass |
| FT-05 | 2.4.3 Windows + watermark | `test_2_4_3_windowed_aggregates`, **`test_ft05_late_events_dropped_after_watermark_in_streaming`** (a 19:03 reading arriving after the watermark reached 19:06 is not added to the closed [19:00, 19:05) window) | ✅ Pass |
| FT-06 | 2.4.5 Anomalies | `TestAnomalyRules` (3), `test_zero_drop_and_capacity_thresholds_scale`, `test_2_4_5_rolling_and_profile_anomaly_detection`, `test_missing_readings_detection`, **`test_ft06_low_false_positive_rate_on_normal_stream`** (bound: < 1 % alerts on 2,100 normal readings, 0 missing-readings alerts) | ✅ Pass |
| FT-07 | End to end | `test_end_to_end_structured_streaming_file_to_parquet`, `test_ft05_...` (also checks `--outputs` writes only the selected dataset) | ✅ Pass |
| — | Config / tools | `test_default_interval_seconds_env_precedence`, `test_window_math_helpers`, `test_parse_outputs`, `test_anomaly_accuracy_matching`, `test_median_aggregation_and_chart_generation` | ✅ Pass |

## Anomaly detection accuracy (finding 3, finding 4)

Measured with `src/analysis/anomaly_accuracy.py` against the mock generator's ground-truth file.
Data: 200 meters × 12 one-minute batches (19:00–19:11), seed 42, 3 % anomalies, 2 % invalid,
2 % late, 2 % missing readings. "Before" is commit `4e8a1a7`; "after" is commit `2b7f063`.
Run-once never closes the last windows (the watermark stops at 19:09), so missing readings can
only be judged in the closed window [19:00, 19:05). The "closed windows" rows score only events before 19:05.

### Realistic interval (60 s, `kWh` = energy per minute, contract C1)

| Scope | Version | Alerts | Precision | Recall | Spike P / R | Zero-drop P / R | Missing P / R |
|---|---|---:|---:|---:|---|---|---|
| Whole run | before | 342 | **19.3 %** | 64.1 % | 26.5 % / 69.2 % | 4.9 % / 100 % | – / 0 % |
| Whole run | after | 111 | **91.9 %** | 79.6 % | 86.7 % / 100 % | 72.2 % / 100 % | 94.1 % / 36.4 % |
| Closed windows | before | 266 | **11.7 %** | 59.6 % | 25.0 % / 33.3 % | 3.0 % / 100 % | – / 0 % |
| Closed windows | after | 69 | **97.1 %** | 90.4 % | 100 % / 100 % | 100 % / 100 % | 94.1 % / 70.6 % |

Before the fix, the hourly baselines were compared with per-minute energy, so almost every reading
looked like a drop (264 drop alerts). Voltage sag and swell were 100 % / 100 % in every run.

### Old convention (3600 s, isolates the false-positive fixes)

| Scope | Version | Alerts | Precision | Recall |
|---|---|---:|---:|---:|
| Whole run | before | 117 | 59.8 % | 68.0 % |
| Whole run | after | 77 | **90.9 %** | 68.0 % |
| Closed windows | before | 43 | 81.4 % | 67.3 % |
| Closed windows | after | 35 | **100 %** | 67.3 % |

Recall stays at 68 % here only because missing readings cannot be detected with hourly readings in a
5-minute window (expected count < 2). Every injected spike, zero drop, sag and swell is still found.

Remaining false alerts after the fix (60 s run):

- 7 z-score alerts at |z| ≈ 3.0–3.3, on readings 8–11 of a meter. That is 0.3 % of readings. The mock's noise is 0.6 × the profile std, so the 0.5 × floor rarely applies.
- 2 missing-readings alerts in the 18:55 window. Late readings (shifted 5–10 min) were the only readings in that window, so the meter looks almost silent there.

Missing-readings recall in closed windows is 70.6 %. By design, a gap in a window's first slot is not
judged, because it cannot be told apart from a meter or pipeline starting mid-window.

## Sampling accuracy, requirement Q4 (finding 7)

Measured with `src/analysis/sampling_accuracy.py`. The 10 % hash-by-meter sample is scaled up by
1 / 0.1 and compared with the full total per 5-minute window and district.

| Fleet | Fleet-level error | Median abs. error per window × district | Mean | Max |
|---|---:|---:|---:|---:|
| 200 meters (≈ 20 sampled) | −56.1 % | 75.6 % | 65.2 % | 100 % |
| 1,000 meters (≈ 100 sampled) | **+0.06 %** | 32.2 % | 60.3 % | 468 % |

At 1,000 meters the fleet total is estimated almost exactly, but per-district estimates are poor.
Load is heavy-tailed: 7 % industrial meters carry most of the energy, so whether a district's sample
contains an industrial meter decides its error. Suggested wording for the report: hash-by-meter
sampling is reliable for fleet-level load, not for per-district load at 10 %. Stratifying the sample by
`customer_type`, or a higher rate, would fix that.

## How to reproduce

```bash
python -m src.harness.mock_stream_generator --stream-dir tmp_eval/s60/in --num-meters 200 --num-batches 12 \
  --step-minutes 1 --interval-seconds 60 --missing-rate 0.02 --seed 42 --ground-truth tmp_eval/s60/ground_truth.csv
docker compose run --rm spark-test python3 src/spark_jobs/pipeline.py --source file --input-dir tmp_eval/s60/in \
  --sink parquet --run-once --interval-seconds 60 --output-dir tmp_eval/s60/out --checkpoint-dir tmp_eval/s60/chk
docker compose run --rm spark-test python3 -m src.analysis.anomaly_accuracy --output-dir tmp_eval/s60/out \
  --ground-truth tmp_eval/s60/ground_truth.csv --until 2026-11-20T19:05:00Z
docker compose run --rm spark-test python3 -m src.analysis.sampling_accuracy --output-dir tmp_eval/s60/out
```
