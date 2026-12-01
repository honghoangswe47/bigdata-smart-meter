# WBS 2.6.2 — Functional test results

Run on 30/11/2026 with `docker compose run --rm spark-test` on the stack image `meterstack/spark`
(Apache Spark 3.5.9, Python 3.10.12, pytest 9.2.0, local mode `local[2]`).
JUnit report: [`docs/test_reports/junit.xml`](test_reports/junit.xml).

**Result: 52 tests passed, 0 failed, 0 skipped** (22 pure-Python unit tests, 18 simulator unit tests, 12 PySpark functional tests; plus 17 subtests, which the JUnit file counts separately). Last run on 1/12 after the missing-readings fix (see the end of this page); the suite passed twice in a row.

## Results by test-plan ID

| FT-ID | Stage | Test(s) | Result |
|---|---|---|---|
| FT-01 | 2.1.3 Profiles | `TestProfileDerivationAndHarness` (3 tests), `test_profile_baselines_scale_with_interval`, `test_mock_generator_interval_energy_and_labels` | ✅ Pass |
| FT-02 | 2.4.1 Filter | `TestValidationRules` (3), `test_2_4_1_ingest_parse_and_filter`, `test_c2_kafka_timestamp_column_passthrough` | ✅ Pass |
| FT-03 | 2.4.2 Sampling | `TestSamplingRules` (3), `test_2_4_2_hash_by_meter_and_reservoir_sampling`, `test_sampling_accuracy_math` | ✅ Pass |
| FT-04 | 2.4.4 Join | `test_2_4_4_stream_static_enrichment` | ✅ Pass |
| FT-05 | 2.4.3 Windows + watermark | `test_2_4_3_windowed_aggregates`, **`test_ft05_late_events_dropped_after_watermark_in_streaming`** (a 19:03 reading arriving after the watermark reached 19:06 is not added to the closed [19:00, 19:05) window) | ✅ Pass (test fixed 30/11, see below) |
| FT-06 | 2.4.5 Anomalies | `TestAnomalyRules` (3), `test_zero_drop_and_capacity_thresholds_scale`, `test_2_4_5_rolling_and_profile_anomaly_detection`, `test_missing_readings_detection`, `test_missing_readings_outage_across_window_boundary`, `test_rolling_detector_rebaselines_after_level_shift`, **`test_ft06_low_false_positive_rate_on_normal_stream`** (bound: < 1 % alerts on 2,100 normal readings, 0 missing-readings alerts) | ✅ Pass |
| FT-07 | End to end | `test_end_to_end_structured_streaming_file_to_parquet`, `test_ft05_...` (also checks `--outputs` writes only the selected dataset) | ✅ Pass |
| — | 2.3.1/2.3.2 Simulator | `tests/test_simulator.py` (16): payload contract, kWh scaling (C1), fault rates, outages, no natural zeros, late readings keep their timestamp and are sent 5–10 min later, rate control, worker loop | ✅ Pass |
| — | Config / tools | `test_default_interval_seconds_env_precedence`, `test_window_math_helpers`, `test_parse_outputs`, `test_anomaly_accuracy_matching`, `test_anomaly_accuracy_reads_simulator_labels_and_outages`, `test_median_aggregation_and_chart_generation` | ✅ Pass |

## Anomaly detection accuracy (finding 3, finding 4)

The tables in this section were measured on the mock stream with the earlier detector settings
(z 3.0, lookback 12, min 8 samples, std floor 0.5). The current settings and the live simulator
results are in the last section.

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

## Follow-up fixes and live simulator check (30/11/2026)

The first live run on simulator data (1,000 meters, 10 s interval, 4 min) raised 280 spike alerts for
109 injected spikes, 200 zero drops for 139, and 118 consumption drops for none. Three causes, all fixed:

| Fix | Where | What changed |
|---|---|---|
| Natural zeros | `src/ingestion/simulator.py` | `max(0, gauss)` read exactly 0 on about 0.6 % of residential draws. Normal readings are now redrawn below a standby floor of 10 % of the hourly mean, so only an injected `zero_drop` reads 0. A lognormal was tested and rejected: with the profiles' spread it puts about 1.2 % of normal readings above +3 sigma, so false spikes would double. |
| Noisy rolling std | `src/common/rules.py` | With 8–12 previous readings, the sample std alone flagged about 0.65 % of normal readings as spikes and 0.65 % as drops (simulated; it matches the live counts). New defaults: lookback 30, min 12 samples, std floor 0.8 × profile std, z ≥ 3.5. Simulated false-alert rate: about 0.07 % each way. `--zscore-threshold` now takes its default from `rules.py` instead of a hard-coded 3.0. |
| Stuck baseline | `src/spark_jobs/anomaly_detection.py` | Alerted readings were left out of the history, so after a real level shift the baseline never moved (8,128 spike alerts in one run). They now go in clipped to expected ± z × std: one spike moves the baseline only slightly, and a meter whose usage triples re-baselines within about 5 readings (simulated: 5 alerts instead of 140). |
| Late readings | `src/ingestion/simulator.py` | A late reading reused an earlier timestamp and overwrote that reading's `_id`. It now keeps its true timestamp and is sent 5–10 minutes later; readings still held when a run stops are sent then. |

Two tests were also fixed. Neither change is in the pipeline code:

- **FT-06 and FT-07 (test helper).** Spark's file source orders files by modification time in milliseconds. The helper wrote all batch files in the same millisecond, so their order was random. Then a later batch could advance the watermark first, and earlier readings were dropped as late (150 false missing-readings alerts in one run). Each file now gets its own modification time, one second apart.
- **FT-05.** Since Spark 3.4, a stateful operator drops late rows using the previous batch's watermark but closes windows with the current one. So a late row in the batch right after the watermark jump still lands in the window being closed. The test passed only when the random file order happened to add an extra batch. It now has one more batch before the late row, so it tests what it claims.

**Live check after the fixes.** 1,000 meters, 10 s interval, 7 minutes, fresh pipeline (`--sink both`, rolling mode), ground truth `perf/ground_truth/livecheck2.csv` (not committed):

| Check | Result |
|---|---|
| Delivery | 42,781 sent → 42,321 enriched + 460 invalid. Nothing lost or overwritten. |
| Latency (indexed_at − kafka_timestamp) | p50 6.3 s, p95 9.5 s, p99 10.6 s |
| Consumption spike | 236 alerts, 200 of 200 injected found: precision 84.7 %, recall 100 % |
| Sudden zero drop | 220 alerts, 220 of 220 found: 100 % / 100 % |
| Consumption drop | 4 alerts, none injected (was 118) |
| Voltage sag / swell | 190 of 190 (100 % / 100 %); 191 of 191 with 4 extra swells (97.9 % / 100 %) |
| Missing readings | 0 alerts for 219 injected. Fixed on 1/12, see the next section. |

The 36 false spikes are ordinary noise just past the threshold (z from 3.5 to 5.1, 0.085 % of
readings), 27 of them on residential meters. A threshold of z 4.0 would remove about half of them.

**Missing readings** raised no alert: the detector needs at least 4 of 30 readings missing in a
5-minute window, and the simulator only dropped single readings. Fixed on 1/12 (next section).

The anomaly query's batches take about 10.5 s at 100 msg/s, against about 5 s for the other six
queries, which share the worker's 2 cores. The longer history is not the cause: offline, 1,000 meters
per batch take about 0.5 s with lookback 12 or 30.

## Missing readings fix and live check (1/12/2026)

**Problem.** The missing-readings detector is built to find outages: a meter that misses at least 4
of its 30 readings in a 5-minute window (10 s interval; tolerance 10 %, at least 1). That is the right
target, because single dropped readings are normal noise. But two things meant it never fired:

1. The simulator only dropped single readings, so no window ever lost 4.
2. The detector skipped every window whose first reading came late, to avoid false alerts when the
   pipeline starts mid-window. That also skipped every window that starts inside an outage, so an
   outage crossing a window boundary was only seen in its first window, and one that started right at a
   boundary was not seen at all.

**Changes.**

| Where | Change |
|---|---|
| `src/ingestion/simulator.py` | New fault: **outage**, a meter silent for 60–240 simulated seconds. `--outage-rate` is per meter per simulated hour (default 0.2), so it gives the same number of outages at 1 s and 10 s intervals. Every silent interval is logged as `outage` in the ground truth. A meter sends at least once between two outages. |
| `src/spark_jobs/anomaly_detection.py` | `missing_readings_windows` emits every final meter window with a `starts_late` flag. `MissingReadingsDetector` (foreachBatch) judges them and skips a late-starting window only when it is the meter's **first** window in this run. The set of meters seen lives in the driver; after a restart it is empty again, which is correct, because a restart is a mid-window start. `detect_missing_readings` keeps the old, stateless rule. |
| `src/spark_jobs/pipeline.py` | The `meter-anomaly-alerts-missing` query uses the new detector. |
| `src/analysis/anomaly_accuracy.py` | Reads the simulator's labels (`missing_reading` → `missing`, `invalid:<kind>` → `invalid`), scores `outage` labels, and adds an `outage (events)` row: an outage counts as found if any of its intervals is. |

**Live check.** 1,000 meters, 10 s interval, 9 minutes, `--outage-rate 1.0` to get enough outages
(ground truth `perf/ground_truth/livecheck3.csv`, not committed), then 2.5 minutes of clean readings to
close the next window. Scored on the one window that is fully judged, [07:10, 07:15). The window
before it is every meter's first window, and the one after it contains the gap between the two runs.

| Kind | Injected | Found | Recall | Alerts | Precision |
|---|---:|---:|---:|---:|---:|
| Outage (events) | 107 | 98 | 91.6 % | 96 | 100 % |
| Outage (silent intervals) | 1,211 | 1,195 | 98.7 % | | |
| Single missing reading | 136 | 15 | 11.0 % | | |
| Spike | 152 | 152 | 100 % | 175 | 86.9 % |
| Zero drop | 126 | 126 | 100 % | 132 | 95.5 % |
| Voltage sag / swell | 149 / 147 | 149 / 147 | 100 % | 149 / 148 | 100 % / 99.3 % |

- All 96 missing-reading alerts are explained by an injected gap. There were no false alerts.
- 33 outages covered the window's first slot. The old rule would have skipped all of those windows;
  the new rule found 30 of them.
- The 9 missed outages each had only 1–3 silent readings inside the scored window, below the 4-reading
  threshold. The rest of each lies in a neighbouring window that could not be scored here. In a
  continuous stream that part is judged too, so event recall in a long run should be higher.
- Single dropped readings are not targeted (recall 11 %, only when they fall in an alerted window).
  This is by design: alerting on one missing reading in 30 would flag about half of all meter windows,
  because invalid and very late readings leave gaps too.
- A meter silent for a whole window still produces no row for that window. With outages up to 4
  minutes this does not happen; the window in which the meter comes back alerts.

