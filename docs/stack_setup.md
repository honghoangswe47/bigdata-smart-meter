# Stack setup and operations (WBS 2.2.1, 2.2.2)

One Docker Compose stack for the mini-project. It runs the same way on
**macOS with Apple Silicon** and on **Windows (Docker Desktop + WSL 2)**. Every image has native
`arm64` and `amd64` builds, so there is no emulation and no `platform:` setting.

| Service | Purpose | From your laptop | From other containers |
|---|---|---|---|
| `kafka` | Message broker (KRaft, no ZooKeeper) | `localhost:9092` | `kafka:19092` |
| `kafka-init` | One-shot: creates `meter-readings` with `KAFKA_PARTITIONS` partitions, then exits | — | — |
| `spark-master` | Spark master; the job's driver runs here | UI http://localhost:8080, job UI http://localhost:4040 | `spark://spark-master:7077` |
| `spark-worker` | Spark executor (2 cores, 2 GB); scale to 2 for scenarios S4/S5 | UI http://localhost:8081 (8082 for the 2nd) | — |
| `es01` (+ `es02`, `es03` in cluster mode) | Elasticsearch | http://localhost:9200 | `http://es01:9200` |
| `kibana` | Dashboards, Dev Tools | http://localhost:5601 | — |
| `tools` | Python 3.12 + Kafka client, for scripts (on demand) | — | — |
| `spark-test` | Runs the test suite in local mode (on demand) | — | — |

The repository is mounted at `/opt/app` in the Spark, test and tools containers, and `/opt/app` is
on `PYTHONPATH`, so every container imports `src.*` directly and executors see the same files as the driver.
All ports are bound to `127.0.0.1` only. Elasticsearch security is **off**: local development only.

---

## 1. Prerequisites

Both machines need Docker Desktop (Compose v2), Git, 16 GB RAM and about 15 GB free disk.

### macOS (Apple Silicon)

1. Install **Docker Desktop for Mac – Apple silicon**.
2. Docker Desktop → **Settings → Resources**: Memory **12 GB** (minimum 8 GB single mode, 10 GB cluster mode), CPUs 6, Swap 2 GB.
3. Keep VirtioFS file sharing. Rosetta is not needed.

### Windows

1. Windows 10 22H2 or 11 with WSL 2 (`wsl --install` in an admin PowerShell).
2. Docker Desktop for Windows with **Use the WSL 2 based engine** on.
3. Give WSL 2 memory in `%UserProfile%\.wslconfig`, then `wsl --shutdown` and restart Docker Desktop:

   ```ini
   [wsl2]
   memory=12GB
   processors=6
   ```
4. Clone as usual. `.gitattributes` keeps Linux line endings for scripts. Cloning inside the WSL home is faster.

> **No `vm.max_map_count` change is needed.** The stack sets `node.store.allow_mmap=false`.

---

## 2. Start and check

```bash
docker compose up -d
docker compose ps
docker compose run --rm tools python scripts/check_stack.py
```

Wait until `es01` and `kafka` show `(healthy)`; `kafka-init` should show `Exited (0)`. The check
prints PASS for Kafka, the project topic, Spark, Elasticsearch and Kibana, plus document counts
for the pipeline's output indices.

## 3. Smoke test: Kafka → Spark → Elasticsearch

```bash
docker compose run --rm tools python scripts/smoke_producer.py 200
docker compose exec spark-master bash scripts/submit.sh scripts/smoke_stream.py
docker compose run --rm tools python scripts/check_stack.py
```

The first Spark submit downloads the Kafka and Elasticsearch connectors (about 1 minute).
The check should then show `PASS Smoke index 200 document(s)`.

## 4. Run the project pipeline

```bash
docker compose exec spark-master bash scripts/run_pipeline.sh                                   # live, Ctrl+C to stop
docker compose exec spark-master bash scripts/run_pipeline.sh --kafka-offsets earliest --run-once  # drain topic, then stop
docker compose run --rm tools python scripts/replay_mock_to_kafka.py --num-meters 200 --num-batches 10
```

Extra arguments are passed to `src/spark_jobs/pipeline.py` (`--sink parquet`, `--anomaly-mode profile`,
`--window-duration "1 minute"`, ...). Checkpoints go to `checkpoints/cluster/`; delete that folder
to re-read the topic from scratch.

## 4b. Simulator, Elasticsearch setup and dashboards

| Task | Command |
|---|---|
| Simulate 1,000 meters for 10 min | `docker compose run --rm tools python -m src.ingestion.simulator --num-meters 1000 --duration 600` |
| 10,000 meters at 1 msg/s each | `... -m src.ingestion.simulator --num-meters 10000 --metadata data/metadata/meters_metadata_10k.csv --interval-seconds 1 --processes 2 --duration 600` |
| Demo a full day in 24 minutes | `... -m src.ingestion.simulator --num-meters 500 --interval-seconds 900 --time-scale 60 --duration 1440` |
| Check every meter stays in one partition | `docker compose run --rm tools python scripts/check_partition_keys.py` |
| Index templates + `indexed_at` ingest pipeline | `docker compose run --rm tools python scripts/setup_es.py` (`--recreate` also deletes the project indices). `run_pipeline.sh` runs it automatically. |
| Import dashboards on a fresh stack | `docker compose run --rm tools python scripts/setup_kibana.py --from-file` |
| Rebuild dashboards after editing `setup_kibana.py` | `docker compose run --rm tools python scripts/setup_kibana.py` (re-exports `kibana/saved_objects.ndjson`) |

`READING_INTERVAL_SECONDS` in `.env` (decision C1) is read by both the simulator and the pipeline;
keep them equal. The simulator's ground-truth files land in `perf/ground_truth/`.

## 5. Optional: switch to the 3-node Elasticsearch cluster

Set **one line in `.env`**: `COMPOSE_PROFILES=single` (1 node) or `COMPOSE_PROFILES=cluster` (es01–es03).

```bash
docker compose down
# edit .env -> COMPOSE_PROFILES=cluster
docker compose up -d
docker compose run --rm tools python scripts/check_stack.py
```

Each mode keeps its own Elasticsearch data volume. Failover demo (stop a node other than `es01`,
because Kibana and Spark connect through `es01`):

```bash
docker compose stop es02
docker compose exec es01 curl -s "localhost:9200/_cluster/health?pretty"
docker compose exec es01 curl -s "localhost:9200/_cat/shards?v"
docker compose start es02
```

## 6. Scaling for performance scenarios (WBS 2.6.3)

| Change | How |
|---|---|
| 2 Spark workers | `docker compose up -d --scale spark-worker=2` (back to 1: `--scale spark-worker=1`) |
| 6 Kafka partitions | Set `KAFKA_PARTITIONS=6` in `.env`, then `docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --alter --topic meter-readings --partitions 6`. Partitions can only grow; to go back to 3, delete the topic and run `docker compose up -d kafka-init`. Delete `checkpoints/cluster/` whenever the topic is recreated. |

## 7. Everyday commands

| Task | Command |
|---|---|
| Start / status | `docker compose up -d` / `docker compose ps` |
| Logs of one service | `docker compose logs -f kafka` |
| Run tests | `docker compose run --rm spark-test` |
| Pause (keeps containers) | `docker compose stop` |
| Stop and remove containers (keeps data) | `docker compose down` |
| Wipe everything, including Elasticsearch data | `docker compose down -v` |
| Rebuild images after changing requirements | `docker compose build` |

## 8. Memory budget (WBS 2.2.2, measured 30/11/2026)

Measured with `docker stats` on the M4 Pro (Docker Desktop 15.6 GB, 12 CPUs), single mode,
1 worker, while the pipeline processed 500 meters at 10 s intervals with `--sink both`:

| Service | Idle | Under load |
|---|---|---|
| Kafka | 0.4 GB | 0.7 GB |
| Spark master (driver runs here) | 0.2 GB | 1.8 GB |
| Spark worker (×1; +about 2 GB per extra worker) | 0.2 GB | 1.9 GB |
| Elasticsearch single (limit 2 GB) | 1.6 GB | 1.7 GB |
| Kibana | 1.2 GB | 1.2 GB |
| **Total** | **3.6 GB** | **about 7.3 GB** |

Plan on 8 GB for Docker in single mode, 10 GB with 2 workers (S4/S5) and 12 GB for the 3-node
cluster. The perf harness stops Kibana during runs (−1.2 GB). Limits live in `.env`
(`SPARK_WORKER_MEMORY`, `ES01_MEM_LIMIT`, `ES_CLUSTER_MEM_LIMIT`, `KIBANA_NODE_HEAP_MB`). If one
laptop cannot fit everything, split the stack: Kafka + Spark on one laptop, Elasticsearch + Kibana on the other.

## 9. Troubleshooting

| Symptom | Fix |
|---|---|
| A container exits with code `137` | Out of memory. Give Docker more memory (section 1) or lower the limits in `.env`. |
| `port is already allocated` (often 8080) | Change the left-hand port in `compose.yaml`, e.g. `"127.0.0.1:18080:8080"`. |
| Windows: `$'\r': command not found` | Windows line endings. `git add --renormalize .` and commit, or re-clone. |
| Spark: `Failed to find data source: kafka` or `es` | Submit through `scripts/submit.sh`, which adds the connectors. |
| Spark: `unresolved dependency: org.elasticsearch#thirdparty` or `Multiple ES-Hadoop versions detected` | The 9.x connector POM lists internal modules; `submit.sh` excludes them with `SPARK_EXCLUDE_PACKAGES` from `.env`. Keep that line. |
| Kibana import fails with `Cannot read properties of undefined (reading 'layers')` | Hand-written Lens objects have no migration version, so an import migrates them from 7.x. `setup_kibana.py` creates them with `_bulk_create` instead and exports Kibana's versioned file; import only that exported file. |
| Spark: `NoSuchMethodError ... RowEncoder$.apply` when writing to ES | ES-Hadoop 9.x's streaming sink does not work on Spark 3.5. Write with `foreachBatch` + `batch_df.write.format("es")`, as `scripts/smoke_stream.py` does. |
| Spark tests are `SKIPPED` | PySpark is not on `PYTHONPATH`; use `docker compose run --rm spark-test`, not the host Python. |
| A laptop script can't reach Kafka | From the laptop use `localhost:9092`; `kafka:19092` only works inside containers. |
| Cluster stays `red` after switching modes | `docker compose down -v`, then `docker compose up -d` (deletes ES data). |
| Kibana says "server is not ready yet" | Wait 1–2 minutes after Elasticsearch is healthy. |

## Versions

| Component | Version | Set in |
|---|---|---|
| Apache Kafka (`apache/kafka`) | 4.3.2 | `.env` → `KAFKA_VERSION` |
| Apache Spark (`apache/spark`, Python 3.10, Java 17) | 3.5.9 | `.env` → `SPARK_IMAGE_TAG` |
| Elasticsearch / Kibana | 9.5.6 | `.env` → `STACK_VERSION` |
| Spark Kafka connector | `spark-sql-kafka-0-10_2.12:3.5.9` | `.env` → `SPARK_PACKAGES` |
| Elasticsearch Spark connector | `elasticsearch-spark-30_2.12:9.5.6` | `.env` → `SPARK_PACKAGES`, `SPARK_EXCLUDE_PACKAGES` |
| Python tools | 3.12 | `docker/tools/Dockerfile` |
