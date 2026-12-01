# Member A (Platform & Ingestion): plan to finish

Written 30/11/2026, day 19 of the 30-day window. Submission target 11/12.

## Where things stand (updated 30/11/2026, evening)

The platform half is built and runs end to end on the M4 Pro (Docker 15.6 GB, 12 CPUs): the
simulator writes to Kafka, the pipeline runs on the Spark cluster, Elasticsearch receives idempotent
writes and Parquet the history, and the 4 Kibana dashboards are live. Branch `feat/member-a-platform`
is not merged yet. The full performance campaign waits for the merge with Member B's branch, which
adds `kafka_timestamp` (latency) and the per-interval kWh scaling (C1).

| WBS | Task | Status | Evidence / what is left |
|---|---|---|---|
| 2.1.2 | Architecture + message schema | **Done 30/11** | Contract in `docs/interface_contract.md`; B confirmed C1–C6. Diagram goes into the report. |
| 2.2.1 | Docker Compose stack | **Done 30/11** | `docker compose up -d` + `check_stack.py`: Kafka, topic, Spark, Elasticsearch, Kibana all PASS. |
| 2.2.2 | Resource check, low-memory profile | **Done on the Mac 30/11** | Measured about 7.3 GB under load, 3.6 GB idle (`docs/stack_setup.md` §8). Still to do: repeat on the partner's Windows laptop. |
| 2.3.1 | Meter simulator | **Done 30/11** | `src/ingestion/simulator.py`, 14 unit tests. 1,000 meters at 1 s: 994.7 msg/s (target 1,000), 150,231 sent, 0 undelivered. 10,000 meters with 2 processes: about 9,930 msg/s. Ground truth per run in `perf/ground_truth/`. |
| 2.3.2 | Kafka producer, keyed by meter_id | **Done 30/11** | murmur2 partitioner; `check_partition_keys.py`: 1,000 keys, each in exactly one partition (49k/53k/49k messages over 3 partitions). |
| 2.4.6 | Sinks to ES and Parquet | **Done 30/11** | ES-Hadoop batch writes in `foreachBatch` with deterministic ids, `--sink both`, `scripts/setup_es.py` (templates, `indexed_at` pipeline). Six-minute continuous run: 20,089 readings, 1,495 meter windows, 20 district windows, **0 duplicate ids** although windows were re-emitted up to 24 times. |
| 2.5.1 | Index mappings + 4 Kibana dashboards | **Done 30/11** | Live load, Top consumers, Anomalies, Load by district & daily profile. `kibana/saved_objects.ndjson` re-imports into an empty Kibana (`setup_kibana.py --from-file`) and renders with data. |
| 2.6.1 | Test plan | Done | Measurement method below. |
| 2.6.3 | Perf harness + runs | **Done 1/12** | S1–S5 × 3, all 15 runs OK (`perf/run_campaign.sh`, `perf/results/benchmarks.csv`). Kept up at every load up to 9,800 msg/s; p50 latency 3.2–4.9 s. |
| 2.6.4 | Results analysis + bottlenecks (from B) | **Done 1/12** | `docs/performance_results.md`: worker CPU is the limit, `meter-anomaly-alerts` is the slowest query (4.6 s of the 5 s trigger at 9,800 msg/s); per-query breakdown in `src/analysis/run_breakdown.py`. |
| 2.7.1 / 2.7.3 / 2.7.4 | Report chapters, cleanup, video | — | Scheduled below. |

## Schedule (compressed)

The critical path is simulator → idempotent sink and latency fields → perf harness → perf runs →
B's analysis (2.6.4) → performance chapter. Kibana is not on that path, so it comes after the runs.
The seminar is already finished and is out of scope for this plan.

| Date | Member A work | Done when | Hand-off |
|---|---|---|---|
| **Mon 30/11** | ✅ Merge stack, verify end to end. Raise Docker memory and start the full stack with Kibana. Send B the evaluation and decisions C1–C6. | `check_stack.py` all PASS, including Kibana | B: answers on C1–C6 |
| **Tue 1/12** | ✅ (done 30/11) 2.3.1 + 2.3.2 simulator and producer | 1,000 meters at 1 msg/s per meter for 10 minutes; ground-truth anomaly log written | B: tests the pipeline on simulator data |
| **Wed 2/12** | ✅ (done 30/11) 2.4.6 sink: deterministic ids, `--sink both`, ES templates + `indexed_at` ingest pipeline. | Re-running a window does not duplicate it; Parquet history in `output/` | B: has merged C1 + C2 (kWh scaling, `kafka_timestamp`) |
| **Thu 3/12** | ✅ (done 30/11) 2.6.3 harness: progress listener, lag monitor, docker-stats sampler, `perf/run_scenario.sh`. Dry run of S1. | One S1 run produces a complete CSV row | — |
| **Fri 4/12** (can move to 1/12) | 2.6.3 runs: merge B's branch, then S1–S5 × 3 (about 2 h, Kibana stopped): `bash perf/run_scenario.sh <scenario> <repeat>` | `perf/results/benchmarks.csv` with 15 rows | **B: CSV for 2.6.4** (planned 3/12, one day late) |
| **Sat 5/12** | ✅ (done 30/11) 2.5.1 Kibana: data views + 4 dashboards, exported to `kibana/`. | `scripts/setup_kibana.py` recreates all dashboards on a fresh stack | B: dashboard screenshots for the slides |
| **Sun 6/12** | Sync. Report: architecture + implementation chapters. | Chapter drafts in the shared report | B: results section (2.6.4) |
| **Mon 7/12** | Performance chapter, using B's analysis. Buffer: re-run any scenario whose 3 repeats disagree. | Chapter draft; no scenario with a run >20 % off its median left unexplained | — |
| **Tue 8/12** | 2.7.3 cleanup: README, one-command run on a fresh clone, remove dead code. Report final. | Fresh clone: `docker compose up -d` + 3 commands reach the dashboards | — |
| **9–10/12** | Record and edit the project video (2.7.4). Cross-review (4.1). | Checklist done | Both |
| **Fri 11/12** | Submit to the LMS (4.2) | — | Both |

If a day slips, cut scope in this order: dashboard polish, then scenario S5 (keep S1–S4), then the
reservoir-sampling extras. Never cut the 3 repeats per scenario.

## Post-merge live check (30/11, both branches merged)

The run used 1,000 simulated meters at the default 10 s interval for 4 minutes. The pipeline and
the simulator used the same `READING_INTERVAL_SECONDS`, and the pipeline started fresh.
45/45 tests pass on the merged branch.

| Check | Result |
|---|---|
| Delivery | 24,880 sent → 24,229 enriched + 263 invalid. The gap is mostly the 233 "late" readings, which reuse an earlier timestamp and so overwrite that reading's `_id` (see 3 below). |
| Latency (C2) | Now measurable: p50 6.6 s, p95 9.2 s at 100 msg/s. The 5 s trigger dominates; try `TRIGGER_INTERVAL=1 seconds` in the perf campaign. |
| Duplicates | 0 duplicate window ids |
| Voltage alerts | sag 95 of 97 injected, swell 107 of 110 |
| kWh alerts | spike 280 vs 109 injected, zero drop 200 vs 139, consumption drop 118 vs 0. Too many false positives on simulator data. B's 92 % precision was measured on the mock stream, which has less noise. |
| Missing readings | 3 alerts vs 120 injected. (Corrected 30/11: the cause is the detector's tolerance, not unclosed windows. See below.) |

Follow-ups before the perf campaign (fixed 30/11, results in [test_results.md](test_results.md#follow-up-fixes-and-live-simulator-check-30112026)):

1. ✅ **Simulator (A): natural zeros.** Normal readings are redrawn below a standby floor (10 % of the hourly mean), so only an injected `zero_drop` reads 0. Lognormal was rejected: it would raise false spikes.
2. ✅ **Detector (B): stuck baseline.** Alerted readings go into the history clipped to expected ± z × std, so a meter re-baselines after a level shift. Also new defaults in `src/common/rules.py` (lookback 30, min 12, std floor 0.8, z 3.5), because the noisy std of 8–12 readings caused most false spikes and drops. **B to review.**
3. ✅ **Simulator (A): late readings.** They keep their true timestamp and are sent 5–10 minutes later.
4. **Ops.** Always pass one `READING_INTERVAL_SECONDS` to both sides. `perf/run_scenario.sh` does this; a manual `--interval-seconds` on the simulator alone does not. When deleting indices, name them, and add `?ignore_unavailable=true`; Elasticsearch rejects wildcard deletes.

Live check after the fixes (1,000 meters, 10 s, 7 min): no readings lost; spikes 200 of 200 found with 36 false (was 171 false); zero drops 220 of 220 with none false; 4 false drops (was 118); latency p50 6.3 s, p95 9.5 s.

✅ **Missing readings (fixed 1/12).** The simulator injects outages (`--outage-rate`, per meter-hour, 60–240 s), and the detector now judges windows that start inside an outage (it skips a late-starting window only as a meter's first window). Live check: 98 of 107 outages found, 96 alerts, no false ones. **B to review** `MissingReadingsDetector`. Details in [test_results.md](test_results.md#missing-readings-fix-and-live-check-1122026).

## Specs for the remaining build work

### 2.3.1 / 2.3.2 Simulator and producer: `src/ingestion/simulator.py`

Run it with `docker compose run --rm tools python -m src.ingestion.simulator --num-meters 1000 --interval-seconds 1 --duration 300`.

- **Meters.** Read `data/metadata/meters_metadata.csv` (decision C6). For N > 1,000, regenerate the
  file with `python -m src.profiles.derive_profiles --generate-default --num-meters 10000`. Commit
  the 10,000-row file so both members use the same population.
- **Values (decision C1).** Read the meter's customer type and the hour of the simulated clock.
  Take the hourly mean and std from `data/profiles/load_profiles.json`, draw a value, then scale it
  to the interval: `kWh = max(0, gauss(mean, std)) × interval_s / 3600`. Voltage is `gauss(240.8, 3.2)`.
- **Clock.** By default `event_time = now`. `--time-scale 60` makes one real second count as one
  simulated minute, so the dashboard demo shows a full daily profile in 24 minutes.
- **Injected faults.** `--anomaly-rate` covers spikes (5–7σ), zero drops, voltage sag and voltage
  swell. `--missing-rate` skips readings. `--invalid-rate` covers the 5 invalid kinds in
  `mock_stream_generator.py`. `--late-rate` delays readings by 5–10 minutes. Write each injected
  fault to `perf/ground_truth/<run>.csv` (meter_id, event_time, kind), so B can report precision and recall.
- **Producer.** Use confluent-kafka with `key=meter_id` and `partitioner=murmur2_random` (the same
  hashing as Java clients). Settings: `linger.ms=20`, `batch.size=131072`, `compression.type=lz4`,
  `acks=1`. Leave the record timestamp as CreateTime; it is the send time used for latency (decision C2).
- **Rate control.** Use a token bucket at `num_meters / interval_s` messages per second. Print the
  achieved rate every 5 s. If one process cannot reach 10,000 msg/s, add `--processes K` and give each process a slice of the meters.
- **Tests.** Add `tests/test_simulator.py`. Check that the payload matches the contract, that the
  same meter always lands in the same partition, that the injected-fault counts are about right for
  a fixed seed, and that the kWh scaling is correct.

### 2.4.6 Sinks: `src/spark_jobs/sinks.py` (agree the change with B)

- **Write through `foreachBatch`, never `writeStream.format("es")`.** ES-Hadoop 9.5.6 is built
  against Spark 3.4, and its streaming sink fails on Spark 3.5 with `NoSuchMethodError RowEncoder.apply`
  (seen on 30/11). Its batch writer works; `scripts/smoke_stream.py` shows the pattern.
- Add a `doc_id` column for each dataset (decision C3). Write with the ES-Hadoop connector inside
  `foreachBatch`, using `format("es")`, `es.mapping.id=doc_id`, `es.nodes=es01` and
  `es.nodes.wan.only=true`. The connector retries failed bulk items, whereas the current
  `requests` sink ignores per-item errors in a 200 response. Use `es.mapping.exclude=doc_id`.
- Add `--sink both`: each micro-batch goes to Elasticsearch (the live index) and is appended to
  Parquet under `output/<dataset>/` (the history the report queries).
- Run `scripts/setup_es.py` before the pipeline starts. It creates the **index templates** from
  decision C4 and an **ingest pipeline** that sets `indexed_at = _ingest.timestamp`. Each template
  sets `index.default_pipeline` to that pipeline, uses 1 shard and 0 replicas in single mode, and a
  `refresh_interval` of 1 s.

### 2.5.1 Kibana: `kibana/` + `scripts/setup_kibana.py`

Create one data view per index, with time field `window_start` or `event_time`. Build four dashboards, the ones the requirements name:

1. **Live load.** District `total_kwh` over time, from `district-window-aggregates`, plus active meters and readings per second.
2. **Top consumers.** Top 10 meters by `total_kwh` in the last window, split by `customer_type`, from `meter-window-aggregates`.
3. **Anomalies.** Alerts over time by `anomaly_type`, severity breakdown, a table of the latest alerts, and alerts per district.
4. **Load by district / daily profile.** Average kWh by hour of day per customer type, from `meter-readings-enriched`, plus a district comparison.

Export them with the saved-objects API to `kibana/saved_objects.ndjson`. The setup script imports them, so the dashboards are code and survive `down -v`.

### 2.6.3 Performance harness: `perf/`

| Metric | How it is measured | Why this way |
|---|---|---|
| Throughput (msg/s) | `processedRowsPerSecond` and `numInputRows` from a PySpark `StreamingQueryListener`, for the `meter-readings-enriched` query only. Written to `perf/results/<run>/progress.jsonl`. | Every query reads the topic independently, so read one query consistently. |
| Consumer lag | Kafka log-end offsets minus the query's `endOffset` per partition (`perf/lag_monitor.py`), sampled every 5 s. Record the median, and the maximum after warm-up. | **Spark does not commit offsets to a Kafka consumer group**, so `kafka-consumer-groups.sh` shows nothing. With a 5 s trigger the lag never goes below about rate × 5 s (one trigger of backlog): the S1 dry run held steady at 5.7–6k at 1,000 msg/s. Read **growth**, not the absolute level, as the sign of overload. |
| End-to-end latency | ES percentiles of `indexed_at − kafka_timestamp` on the enriched index for the run window. Report p50 in `e2e_latency_ms` and add a `e2e_latency_p95_ms` column. | Includes the producer, Kafka, Spark, the sink and the ES refresh. |
| CPU %, memory MB | `docker stats --no-stream --format json` every 5 s for the Spark worker(s). Mean over the steady state. | Shows whether the bottleneck is Spark CPU or memory. |

The procedure for each run is in `perf/run_scenario.sh <scenario> <repeat>`:

1. Reset: delete `checkpoints/cluster/` and the indices, recreate the topic with P partitions, and scale the workers.
2. Start the pipeline from `latest` offsets.
3. Start the simulator at `num_meters` msg/s (1 s interval) for 60 s of warm-up plus 300 s measured.
4. Collect the metrics and append one row to `perf/results/benchmarks.csv`, in the column order of decision C5.

Keep conditions the same for every run: the same laptop on power, other apps closed, Kibana
stopped, Elasticsearch in single mode. Record the hardware in the report.

## Risks for the remaining 12 days

| Risk | Mitigation |
|---|---|
| Docker memory (5.8 GB now) causes OOM kills during perf runs | 12 GB for Docker. Kibana off during runs. If it still fails, split across laptops: Kafka + Spark on one, ES on the other. |
| The 6 parallel queries cap throughput below 10,000 msg/s | Expected, and a finding for the report. If S5 cannot be sustained, report the sustainable rate. B can add an option to start fewer outputs, or one `foreachBatch` fan-out. |
| B's changes for C1/C2 land late and block the latency metric | Fallback: use `ingested_at` (Spark processing time) minus the producer timestamp written into a JSON field. |
| Perf runs are noisy | 3 repeats, report the median, same conditions for every run (above). |
