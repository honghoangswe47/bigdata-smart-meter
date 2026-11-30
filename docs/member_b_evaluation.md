# Member B (Stream Analytics): evaluation

Reviewed 30/11/2026 against the WBS, on commit `870bec5` plus the stack merge.

How it was checked:

- Read every module in `src/` and both test files.
- Ran the test suite twice: on B's own image (Spark 3.5.3, Python 3.8) and on the merged stack image (Spark 3.5.9, Python 3.10).
- Ran the pipeline live on the cluster: Kafka → Spark (master + 1 worker) → Elasticsearch, using 2,000 replayed mock readings.

## Verdict

**Strong analytics half, ready for integration, with four issues to fix before the perf runs (by 2/12).**
Every Spark stage in the WBS (2.4.1–2.4.5) is implemented, modular and tested. The validation and
anomaly rules live in one shared module (`src/common/rules.py`), which keeps the Spark code and the
tests in agreement. The remaining problems come from contract details the two halves never had to agree on
before integration, mostly: what `kWh` means, document ids, and timestamps for latency.

| Check | Result |
|---|---|
| Tests | **19/19 pass** on both images (about 13 s) |
| Live run | 2,000 sent → **1,955 valid + 45 invalid**, so nothing was lost or double-counted. All 6 indices were filled: 621 meter windows, 28 district windows, 98 alerts, 168 sampled readings. |
| Duplicate windows in ES | 0 in this run-once test. Continuous runs will create duplicates (finding 2). |

## Fix status (30/11/2026, branch `feat/member-b-fixes`)

B confirmed every recommendation and decisions C1–C6. The fixes below are in the commits listed.
Numbers and test results are in [test_results.md](test_results.md).

| # | Finding | Status | Commit |
|---|---|---|---|
| 1 | kWh units (C1) | ✅ Fixed. Baselines, zero-drop thresholds and capacity are scaled by `interval / 3600`. The interval comes from `READING_INTERVAL_SECONDS` or `--interval-seconds`; the mock emits per-interval energy. | `2b7f063`, `c5788db` |
| 2 | ES sink not idempotent | ⏳ Member A (WBS 2.4.6) | — |
| 3 | False positives | ✅ Fixed. Std floor 0.5 × profile std, min 8 samples, flagged readings left out of the history. At a 60 s interval, overall precision went from 19.3 % to 91.9 % (11.7 % → 97.1 % in closed windows), with every spike and zero drop still found. | `2b7f063` |
| 4 | Missing readings not detected | ✅ Fixed. New `missing_readings` alerts go to `meter-anomaly-alerts-missing`: 94.1 % precision, 70.6 % recall in closed windows. | `2b7f063` |
| 5 | Cost of 6 queries | ✅ `--outputs` / `PIPELINE_OUTPUTS` option added. The single `foreachBatch` fan-out is not built; the bottleneck write-up belongs in 2.6.4. | `2b7f063` |
| 6 | Test gaps, no results document | ✅ FT-05 and FT-06 tests added, plus C1, C2, missing-readings and `--outputs` tests: 31 tests pass. JUnit report and `docs/test_results.md` written. A Kafka source test is still missing; it is covered by the live stack runs. | `76e925a` |
| 7 | Q4 sampling accuracy | ✅ `src/analysis/sampling_accuracy.py`. At 1,000 meters: fleet error 0.06 %, median per-district error 32 %. | `76e925a` |
| 8 | Kafka timestamp dropped (C2) | ✅ `kafka_timestamp` on valid, invalid, enriched and sampled rows and on alerts. | `2b7f063` |
| 9 | Integration defaults | ✅ Done in the stack merge | `af0f981` |

## WBS item by item

| WBS | Deliverable | Rating | Evidence and notes |
|---|---|---|---|
| 2.1.1 | Requirements (3–4 questions) | ✅ Done | `docs/requirements.md` has 4 questions (Q1–Q4), each mapped to an output dataset. Q4 promises a measure of how accurate the 10 % sample is; no code computes it yet (finding 7). |
| 2.1.3 | Reference dataset, load profiles | ✅ Done | `derive_profiles.py` supports UCI, London and default modes and builds `meters_metadata.csv`. The committed profiles are the "published reference" defaults, not derived from a downloaded raw file. Run `--uci-file` once and commit the result, so the report can claim real calibration. |
| 2.4.1 | Ingest, parse, validate, filter | ✅ Done | Uses `MapType` parsing, so malformed JSON becomes a row in `meter-readings-invalid` instead of a crash. Each invalid row gets an explicit reason code. Both `kWh` and `kwh` are accepted. Live: 45/45 invalid rows were routed correctly. |
| 2.4.2 | Sampling | ✅ Done | Hash-by-meter (`xxhash64`, deterministic) is in the stream. Reservoir sampling (Algorithm R) is implemented and tested, but only in batch, not in the live pipeline. That is acceptable: the WBS says "reservoir or hash". |
| 2.4.3 | Windowed aggregates + watermark | ✅ Done | Per-meter and per-district windows with a 2-minute watermark. `approx_count_distinct` is used because `countDistinct` is not supported in streaming, and the docs say so. The late-data drop behaviour is not tested (finding 6). |
| 2.4.4 | Stream-static join | ✅ Done | Broadcast left join. Unmatched meters are kept with `customer_type = unknown` and `metadata_matched = false`. |
| 2.4.5 | Anomaly detection | ⚠️ Done with issues | Rolling z-score per meter, with a cold-start fallback to the hourly profile, plus voltage, zero-drop and capacity rules. Issues: kWh units (finding 1), likely false positives (finding 3), and no detection of missing readings (finding 4). |
| 2.6.1 | Test plan | ✅ Done | FT-01–FT-07 and S1–S5 are defined. The measurement method was missing; it is now in `member_a_plan.md`. |
| 2.6.2 | Functional tests | ⚠️ Mostly done | Every stage is tested, and there is an end-to-end file → Parquet test. Gaps: FT-05 (late events) and FT-06 ("0 false positives") are claimed but not tested. There is no "Test results" document, which is the WBS deliverable (finding 6). |
| 2.6.4 | Results analysis | 🟡 Ready, waiting for data | `analyze_results.py` computes medians of the 3 repeats, flags bottlenecks, and writes a Markdown table and 2 charts. The CSV columns are now fixed in contract C5. |
| 2.7.2 | Project slides | ❓ Not in the repo | Due 7–8/12. Ask B for status at the sync. (The seminar is finished and out of scope here.) |

## Findings, in priority order

| # | Severity | Finding | Fix | Owner, due |
|---|---|---|---|---|
| 1 | **High** | **kWh units.** The profiles are kWh per hour, and the mock sends those hourly values every 1–2 minutes. So today a "reading" means "the hourly rate". With real interval energy (contract C1), every z-score, the zero-drop thresholds (`0.25` / `0.005` kWh) and the window totals would be off by a factor of `3600 / interval_s`. | Agree C1. Scale `profile_expected_kwh`, `profile_expected_std` and the zero-drop thresholds by `interval_s / 3600` in `load_profile_baselines`. Set `READING_INTERVAL_MINUTES` from the shared `.env`. Also agree which time zone `hour_of_day` uses (now UTC; the simulator must match). | B, 2/12 |
| 2 | **High** | **ES sink is not idempotent.** `_send_partition_to_es` sends `{"index": {}}` with no `_id`, so aggregates in `update` mode add a new document every time a window is updated, and replays after a restart duplicate raw readings. It also ignores per-item errors: the bulk API returns HTTP 200 even when items fail. Dynamic mapping makes `meter_id`, `district` and `anomaly_type` into `text` fields. | Deterministic ids (C3), the ES-Hadoop connector with retries, and index templates (C4). | A (2.4.6), 2/12 |
| 3 | Medium | **Likely false positives.** The mock injects anomalies into 3 % of readings, about 15 of each of 4 kinds. The live run found 16 voltage sags, 12 swells and 13 zero drops, all close to that. But it found **39 consumption spikes and 18 consumption drops**, and the mock never injects drops. That suggests about 40 of the 98 alerts are false. Cause: the std of only 4–12 previous readings is noisy, and injected spikes stay in the baseline. | Floor the rolling std (for example at `0.5 × profile std`). Leave flagged readings out of the history. Raise `min_rolling_samples` to 8. Measure precision and recall against the simulator's ground-truth log, a good results-chapter metric. | B, 4/12 |
| 4 | Medium | **Missing readings are not detected.** The WBS scope lists "missing readings" as an injected anomaly, but there is no rule for it. | Add a `missing_readings` alert when a meter's `reading_count` in a window is below the expected count (window length ÷ interval), or when a known meter is silent for 2 intervals. | B, 4/12 |
| 5 | Medium | **Cost of 6 streaming queries.** Each output starts its own query, and each query reads and parses the Kafka topic again. That costs about 6× the source work, and adds `isEmpty()` jobs per batch. The rolling detector also keeps history in the driver, and the history is lost on restart. This will dominate throughput in S2–S5. | Keep it for the functional runs, but add `--outputs enriched,meter_windows,...` so perf runs can be compared. Better: one `foreachBatch` that persists the batch and fans out to every sink. Report the effect as a bottleneck finding. | B, 3/12 (option); write-up in 2.6.4 |
| 6 | Low | **Test gaps.** There is no streaming test proving late events are dropped after the watermark (FT-05), no false-positive test on a large normal stream (FT-06), and no Kafka source test. No test-results document exists yet. | Add the 2 tests. Generate a JUnit report (`pytest --junitxml`) and a short `docs/test_results.md` table, FT-ID → pass/fail. | B, 3/12 |
| 7 | Low | **Q4 sampling accuracy is not computed.** | Small batch job on the Parquet output: per window, compare the sampled total ÷ sample rate against the full total, and report the error %. | B, 5/12 |
| 8 | Low | **Kafka record timestamp is dropped.** `read_raw_stream` keeps partition and offset but not `timestamp`, which the end-to-end latency metric needs (C2). | Keep it as `kafka_timestamp` in the enriched and alert outputs. | B, 2/12 |
| 9 | Info | Integration fixes already made in this merge: the defaults pointed at `kafka:9092` and `elasticsearch:9200`, and `--master local[2]` was hard-coded in argparse, so a cluster submit would have silently run in local mode. Now `config.py` and `pipeline.py` read `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `ELASTICSEARCH_URL` and `SPARK_MASTER` from the stack's environment. | — | Done 30/11 |

## Asks for B, in order

1. Confirm contract decisions C1–C6 (`docs/interface_contract.md`) by 1/12.
2. Merge findings 1 and 8 by 2/12; the perf harness needs them.
3. Add the `--outputs` option from finding 5 by 3/12, so the perf runs can measure single-query throughput.
4. Fix findings 3, 4, 6 and 7 by 4–5/12, then run 2.6.4 on A's CSV (arrives 4/12). These are fixes to in-scope work (missing readings is in the original scope), so they respect the 30/11 feature freeze.
