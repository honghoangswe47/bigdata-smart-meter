# Real-time Big Data Analytics for IoT Smart Electricity Meters

Mini-project, topic #6. A simulator streams readings from thousands of virtual meters into Kafka;
Spark Structured Streaming filters, samples, enriches and analyses them; Elasticsearch and Kibana
show the results live; Parquet keeps the history. Everything runs in **one Docker Compose stack**
on macOS (Apple Silicon) and Windows (Docker Desktop + WSL 2).

```mermaid
flowchart LR
  sim["Meter simulator<br/>(tools container)"] -->|"meter-readings<br/>key = meter_id"| kafka[("Kafka 4.3<br/>KRaft")]
  kafka --> spark["Spark 3.5.9 Structured Streaming<br/>filter · sample · join · windows · anomalies"]
  meta[("meters_metadata.csv<br/>load_profiles.json")] --> spark
  spark --> es[("Elasticsearch 9.5<br/>1 or 3 nodes")]
  spark --> pq[("Parquet<br/>output/")]
  es --> kibana["Kibana 9.5<br/>4 dashboards"]
```

The two halves meet at two fixed interfaces, described in [docs/interface_contract.md](docs/interface_contract.md):
the Kafka topic `meter-readings` (input) and the Elasticsearch indices / Parquet datasets (output).

| Owner | Area | Where |
|---|---|---|
| Member A — Platform & Ingestion | Compose stack, simulator, Kafka producer, ES/Parquet sinks, Kibana, performance runs | `compose.yaml`, `.env`, `config/`, `docker/`, `scripts/`, `src/ingestion/` (to do), `kibana/` (to do), `perf/` (to do) |
| Member B — Stream Analytics | Spark jobs, profiles, functional tests, results analysis | `src/spark_jobs/`, `src/common/`, `src/profiles/`, `src/harness/`, `src/analysis/`, `tests/` |

Plans and reviews: [Member A plan](docs/member_a_plan.md) · [Member B evaluation](docs/member_b_evaluation.md) ·
[WBS](docs/Big%20Data%20Mini-project%20&%20Seminar%20—%2030-day%20WBS.md) · [Requirements](docs/requirements.md) · [Test plan](docs/test_plan.md)

---

## Quickstart

Prerequisites: Docker Desktop with **at least 8 GB memory for Docker** (10–12 GB for the 3-node
Elasticsearch cluster). Full per-OS setup: [docs/stack_setup.md](docs/stack_setup.md).

### 1. Start the stack (one command)

```bash
docker compose up -d
```

This starts Kafka, creates the `meter-readings` topic, and starts the Spark master and worker,
Elasticsearch and Kibana. Check that every service is up:

```bash
docker compose run --rm tools python scripts/check_stack.py
```

### 2. Run the analytics pipeline on the cluster

```bash
docker compose exec spark-master bash scripts/run_pipeline.sh
```

It reads `meter-readings` from Kafka and writes the six output indices to Elasticsearch. It keeps
running until you press Ctrl+C. Add `--kafka-offsets earliest --run-once` to process what is in the topic and stop.

### 3. Send readings

Until the meter simulator (WBS 2.3.1) lands, replay Member B's mock stream into Kafka. It already
contains invalid records, anomalies and late events:

```bash
docker compose run --rm tools python scripts/replay_mock_to_kafka.py --num-meters 200 --num-batches 10
```

Then open Kibana at http://localhost:5601, or count documents again with `check_stack.py`.

### 4. Run the tests (WBS 2.6.2)

```bash
docker compose run --rm spark-test
```

This runs all 19 unit and PySpark functional tests in local mode inside the Spark image.
The pure-Python tests also run without Docker: `python -m unittest discover -s tests`.

---

## Member B workflows (offline, no Kafka needed)

```bash
# WBS 2.1.3: load profiles + meter metadata (re-derive from a raw dataset with --uci-file / --london-file)
python -m src.profiles.derive_profiles --generate-default --num-meters 1000

# Local mock stream as JSONL files
python -m src.harness.mock_stream_generator --stream-dir data/sample --num-meters 100 --num-batches 6 --step-minutes 2

# Full pipeline once on the file stream -> Parquet in output/
docker compose run --rm spark-test python3 src/spark_jobs/pipeline.py --source file --input-dir data/sample --sink parquet --run-once

# WBS 2.6.4: analyse a benchmark CSV (3 repeats per scenario -> medians, table, charts)
python -m src.analysis.analyze_results --input-csv perf/results/benchmarks.csv --output-dir output/analysis
```

## Useful addresses

| Service | From your laptop | From containers |
|---|---|---|
| Kafka | `localhost:9092` | `kafka:19092` |
| Spark master UI / job UI | http://localhost:8080 / http://localhost:4040 | `spark://spark-master:7077` |
| Elasticsearch | http://localhost:9200 | `http://es01:9200` |
| Kibana | http://localhost:5601 | — |

Everyday commands, the optional 3-node Elasticsearch cluster, memory budget and troubleshooting:
[docs/stack_setup.md](docs/stack_setup.md).

## Repository layout

```
compose.yaml, .env        one-command stack (Kafka, Spark master/worker, ES 1 or 3 nodes, Kibana, tools, spark-test)
config/                   per-node Elasticsearch settings (single / cluster)
docker/spark/             Spark image = apache/spark 3.5.9 + requirements.txt (master, workers, tests)
docker/tools/             Python 3.12 tools image (simulator, producer, checks, perf harness)
scripts/                  check_stack, smoke test, submit.sh, run_pipeline.sh, replay_mock_to_kafka
src/common/               shared schemas, index names, validation and anomaly rules
src/spark_jobs/           WBS 2.4.1–2.4.5 Spark jobs + sinks + pipeline entry point
src/profiles/ harness/    WBS 2.1.3 load profiles; offline mock stream
src/analysis/             WBS 2.6.4 benchmark analysis
data/                     meters_metadata.csv, load_profiles.json (raw datasets go in data/raw/, not committed)
tests/                    unit + PySpark functional tests
docs/                     WBS, requirements, interface contract, test plan, plans and reviews
```
