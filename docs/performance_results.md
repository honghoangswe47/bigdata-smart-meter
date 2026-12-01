# WBS 2.6.3 / 2.6.4 — Performance results and bottleneck analysis

Campaign run on 1/12/2026, 08:00–09:46 UTC: 5 scenarios × 3 repeats, all 15 runs completed
(`perf/results/campaign.log`). Raw numbers are in `perf/results/benchmarks.csv`, one row per run;
each run folder `perf/results/<run_id>/` keeps the Spark progress events, Kafka lag samples and
`docker stats` samples behind that row.

## Setup

| Item | Value |
|---|---|
| Host | One MacBook, 14 CPU cores, 24 GB RAM. Docker Desktop VM: 12 CPUs, 16 GB. Simulator, Kafka, Spark, Elasticsearch all on this host. Kibana stopped during runs. |
| Stack | Kafka 4.3.2 (1 broker), Spark 3.5.9 standalone (driver on `spark-master`, workers with 2 cores / 2 GB each), Elasticsearch 9.5.6 (1 node) |
| Load | Simulator, 1 reading per meter per second, so offered load ≈ number of meters (msg/s). S5 uses 2 simulator processes. |
| Pipeline | All 7 streaming queries running (enriched readings, invalid readings, sampled readings, meter windows, district windows, rolling anomaly alerts, missing-readings alerts), 5 s processing-time trigger, output to Elasticsearch |
| Run | Fresh topic, indices and checkpoints each run; 60 s warm-up, then 300 s measured |
| Latency | End to end: Kafka record timestamp → Elasticsearch ingest time (`indexed_at`) of the enriched reading |
| Lag | Kafka log-end offset minus the offsets the query has finished, sampled during the measured window |

| Scenario | Meters | Kafka partitions | Spark workers | Question it answers |
|---|---:|---:|---:|---|
| S1_baseline | 1,000 | 3 | 1 | Reference point |
| S2_medium_load | 5,000 | 3 | 1 | Effect of 5× load |
| S3_scale_partitions | 5,000 | 6 | 1 | Effect of more partitions (vs S2) |
| S4_scale_workers | 5,000 | 6 | 2 | Effect of a second worker (vs S3) |
| S5_high_load | 10,000 | 6 | 2 | 2× load on the scaled setup (vs S4) |

Reproduce: `bash perf/run_campaign.sh` (about 1 h 45 min), then

```bash
docker compose --profile '*' run --rm --no-deps spark-test python3 -m src.analysis.analyze_results \
  --input-csv perf/results/benchmarks.csv --output-dir output/analysis --runs-dir perf/results
```

## Results (median of 3 repeats)

| Scenario | Offered (msg/s) | Processed (msg/s) | Keep-up | Latency p50 (s) | Latency p95 (s) | ES write p50 (s) | Lag (msgs) | Lag (s of data) | Worker CPU (%) | Worker mem (GB) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| S1 | 983 | 983 | 1.00 | 3.24 | 5.49 | 0.74 | 4,219 | 4.3 | 76 | 1.9 |
| S2 | 4,905 | 4,902 | 1.00 | 4.06 | 6.22 | 1.51 | 25,080 | 5.1 | 213 | 2.2 |
| S3 | 4,905 | 4,902 | 1.00 | 4.15 | 6.39 | 1.52 | 22,095 | 4.5 | 217 | 1.9 |
| S4 | 4,905 | 4,901 | 1.00 | 4.02 | 6.23 | 1.51 | 27,775 | 5.7 | 333 | 4.2 |
| S5 | 9,805 | 9,799 | 1.00 | 4.86 | 7.16 | 2.22 | 49,078 | 5.0 | 458 | 4.2 |

Worker CPU and memory are summed over all worker containers (100 % = one core). The driver
(`spark-master`) used 52–69 % CPU and 1.7–1.8 GB in every scenario.

![Offered vs processed throughput](figures/throughput_by_scenario.png)

![Latency and consumer lag](figures/latency_and_lag.png)

Spread between repeats: latency p50 stayed within ±7 % of the median in every scenario, except one
run (S2 repeat 2, see "Anomalies in the runs").

### Per-query breakdown

`benchmarks.csv` measures only the enriched-readings query, but all 7 queries read the Kafka topic on
their own and share the same worker cores, so the slowest query sets the limit.
`src/analysis/run_breakdown.py` measures every query from the progress events (full tables in
`output/analysis/query_breakdown.md`). Median batch time per query, in ms, against the 5,000 ms trigger:

| Query | S1 | S2 | S3 | S4 | S5 |
|---|---:|---:|---:|---:|---:|
| `meter-anomaly-alerts` (rolling z-score) | 1,732 | **3,502** | 3,344 | 3,085 | **4,571** |
| `district-window-aggregates` | 1,103 | 2,188 | 2,164 | 2,032 | 3,120 |
| `meter-window-aggregates` | 1,126 | 2,192 | 2,202 | 2,142 | 3,102 |
| `meter-anomaly-alerts-missing` | 1,124 | 2,272 | 2,142 | 2,036 | 3,057 |
| `meter-readings-enriched` | 848 | 1,924 | 1,792 | 1,864 | 2,933 |
| `meter-readings-sampled` | 872 | 1,816 | 1,869 | 1,596 | 2,133 |
| `meter-readings-invalid` | 420 | 587 | 540 | 714 | 948 |

Every query committed the offered rate (keep-up 1.00) in every scenario, and no query's backlog grew
during the measured window (growth at most 22 msgs/s, under 0.3 % of the offered load).

## Analysis

**1. The pipeline kept up in every scenario, up to 9,800 msg/s.** Processed throughput equals the
offered load within 0.1 %, for all 7 queries. So the campaign did not find the maximum throughput:
throughput here is limited by what the simulator sends, not by the pipeline.

**2. The lag is the trigger interval, not a backlog.** A 5 s trigger means each batch fixes its end
offsets when it starts, and new records wait for the next batch. So the steady-state lag is about
5 s of data in every scenario (4.3–5.7 s), whether that is 4,000 or 49,000 messages. A backlog would
show as lag growing over time, and it did not.

**3. Latency rises slowly with load.** Median latency goes from 3.2 s (1k msg/s) to 4.1 s (5k) and
4.9 s (10k); p95 from 5.5 s to 7.2 s. Roughly: about 2.5 s average wait for the next trigger, plus
the batch's own processing, plus the Elasticsearch write. The Elasticsearch part (`spark_to_es_p50`)
grows from 0.7 s to 2.2 s and accounts for most of the increase. The 5k → 10k step costs only
+0.8 s because S5 also has the second worker.

**4. The bottleneck is worker CPU, and the rolling anomaly query uses the most.** With one worker,
CPU at 5k msg/s is 213 % against 2 task slots: the worker is CPU-bound (more than 2 cores because the
JVM adds GC, Kafka fetch and Python threads on top of the tasks). At 10k msg/s the two workers use
458 % against 4 slots. The slowest query is always `meter-anomaly-alerts`: its batch takes
3.5 s of the 5 s trigger at S2 and 4.6 s (91 %) at S5. The reason is how the rolling z-score works:
each batch is joined with the last 30 readings of every meter (up to 300,000 history rows at
10,000 meters), ranked with window functions and checkpointed twice, so its cost grows with the
number of meters, not only the batch size. It is the first query that will exceed the trigger as
load grows. A rough linear extrapolation of its batch time (S4 → S5) puts that point at about
11,000 msg/s with 2 workers, and about 8,000 msg/s with 1 worker (S1 → S2). These are estimates,
not measured.

**5. More partitions alone did not help (S2 → S3).** Going from 3 to 6 partitions changed latency by
+2 % and the anomaly batch by −5 %, both within run-to-run noise. One worker with 2 cores runs at most
2 tasks at a time, and 3 partitions already fill those slots; extra partitions only split the same
work into more tasks. Partitions matter once the cluster has more cores than partitions.

**6. A second worker helps little at 5k but makes 10k possible (S3 → S4 → S5).** At 5k msg/s the
second worker cut the anomaly batch by 8 % and latency by 3 %, while CPU use rose from 217 % to
333 % and memory doubled (1.9 → 4.2 GB). Part of each batch does not spread over workers: the driver
plans 7 queries every 5 s, and the Elasticsearch writes go to one node. Where the second worker
pays off is S5: double the load with only +0.8 s latency, and the anomaly query still inside the
trigger. Our 1-worker extrapolation says the same load would not fit on one worker.

**7. Memory is not a limit.** Workers used 1.9–2.2 GB each and the driver 1.7–1.8 GB, steady over the
run. Nothing was near the container or VM limits.

### Anomalies in the runs

S2 repeat 2 had a stall from about 08:46:10 to 08:47:00 UTC. Batches took 12–20 s instead of 2–4 s,
Spark logged "Current batch is falling behind", lag peaked at 96,000 messages and p95 latency for the
run was 15 s (6.2 s in the other two repeats). Worker CPU spiked to 437 %. The pipeline caught up
without intervention within about a minute. We did not find the cause; JVM garbage collection or
state-store maintenance on the single, already CPU-bound worker are the likely candidates. The
median over 3 repeats keeps this run from skewing the table, but it shows that one worker at
5k msg/s has little slack.

## Limits of these measurements

- Everything shares one laptop: the simulator, Kafka, Elasticsearch and Spark compete for the same
  CPUs. On separate machines the numbers would be better, and Elasticsearch would likely take less
  of the latency.
- The maximum throughput was not reached (point 1). A next scenario, for example 15,000 meters with
  2 workers or 10,000 meters with 1 worker, would find the limit.
- Latency is measured on the enriched-readings query only. Window aggregates are by design emitted
  only after the window and watermark close (minutes, not seconds).
- One Kafka broker and one Elasticsearch node: no replication cost is included.

## How to remove the bottleneck

1. **Read Kafka once.** The 7 queries each read and parse the same topic. One source query with a
   single `foreachBatch` that writes all outputs would remove 6 of the 7 reads and parses. This is
   the largest saving, but it couples the outputs (one slow sink delays all) and loses per-query
   checkpoints.
2. **Cheaper rolling detector.** Keep per-meter running sums (count, mean, M2) in a state store
   (`applyInPandasWithState`) instead of re-joining 30 rows of history per meter every batch; the cost
   then depends on the batch, not on the number of meters.
3. **Trade latency for throughput.** A 10 s trigger halves the per-batch overhead of the 7 queries,
   at the cost of about 2.5 s more average latency.
4. **Scale workers, then partitions.** Add workers first; raise partitions only once total worker
   cores exceed the partition count (6 partitions fit 3 workers of 2 cores).
