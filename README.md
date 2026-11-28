# Smart Electricity Meter Real-Time Big Data Analytics (Member B — Stream Analytics)

Local workspace for **Member B (Stream Analytics)** of the Big Data Mini-project (*Topic #6: Real-time big data analytics for IoT smart electricity meters*), designed to run and test independently offline and integrate cleanly with **Member A (Platform & Ingestion)** via two fixed interfaces: Kafka topic `meter-readings` and Elasticsearch/Parquet outputs.

---

## WBS Coverage (Member B)

| WBS ID | Task | Implementation |
|---|---|---|
| **2.1.1** | Requirements (3–4 analytics questions) | `docs/requirements.md` |
| **2.1.3** | Reference dataset & load profiles | `src/profiles/derive_profiles.py` → `data/profiles/load_profiles.json`, `data/metadata/meters_metadata.csv` |
| **2.4.1** | Spark ingest, parse, validate & filter bad readings | `src/spark_jobs/ingest_filter.py` |
| **2.4.2** | Stream sampling (hash-by-meter & reservoir) | `src/spark_jobs/sampling.py` |
| **2.4.3** | Watermarked windowed aggregates (per meter & district) | `src/spark_jobs/windowed_aggregates.py` |
| **2.4.4** | Stream-static broadcast join with meter metadata | `src/spark_jobs/enrichment.py` |
| **2.4.5** | Real-time anomaly detection (rolling z-score + thresholds) | `src/spark_jobs/anomaly_detection.py` |
| **2.6.1** | Functional & performance test plan | `docs/test_plan.md` |
| **2.6.2** | Functional tests of every analytics stage | `tests/test_logic_unit.py`, `tests/test_spark_functional.py` |
| **2.6.4** | Performance results median aggregation & charts | `src/analysis/analyze_results.py` |

---

## Quickstart 1 — Run Immediately on Local Python (No Docker/Java Needed)

### 1. Generate load profiles, meter metadata, and local mock stream
```powershell
python -m src.profiles.derive_profiles --generate-default --num-meters 1000
python -m src.harness.mock_stream_generator --stream-dir data/sample --num-meters 100 --num-batches 6 --step-minutes 2
```

To re-derive profiles directly from a downloaded raw dataset (place in `data/raw/`):
```powershell
# UCI Individual Household Electric Power Consumption
python -m src.profiles.derive_profiles --uci-file data/raw/household_power_consumption.txt

# Or Kaggle Smart Meters in London (half-hourly CSV)
python -m src.profiles.derive_profiles --london-file data/raw/halfhourly_dataset.csv
```

### 2. Run pure-Python unit tests
```powershell
python -m unittest discover -s tests -v
```
*(PySpark tests skip automatically until run inside Docker.)*

---

## Quickstart 2 — Run Full PySpark Structured Streaming & Tests in Docker

After installing **Docker Desktop**:

```powershell
# 1. Build Member B's lightweight Spark 3.5.3 image (2 GB RAM cap)
docker compose -f docker/docker-compose.member-b.yml build

# 2. Run ALL unit + WBS 2.6.2 PySpark functional tests (including E2E Structured Streaming)
docker compose -f docker/docker-compose.member-b.yml run --rm spark-dev pytest -v

# 3. Run the full streaming pipeline once on local mock data -> output/ (Parquet)
docker compose -f docker/docker-compose.member-b.yml run --rm spark-dev `
  /opt/spark/bin/spark-submit src/spark_jobs/pipeline.py `
  --source file --input-dir data/sample --sink parquet --run-once
```

---

## Integrating with Member A's Kafka & Elasticsearch Stack

See `docs/interface_contract.md` for exact schemas. When Member A's Docker network (`kafka:9092`, `elasticsearch:9200`) is running:

```bash
spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
  src/spark_jobs/pipeline.py \
  --source kafka \
  --kafka-bootstrap kafka:9092 \
  --kafka-topic meter-readings \
  --sink elasticsearch \
  --es-url http://elasticsearch:9200 \
  --anomaly-mode rolling
```

---

## Analyzing Performance Runs (WBS 2.6.4)

Once Member A provides the benchmark CSV (3 repeats per scenario):
```powershell
python -m src.analysis.analyze_results --input-csv path\to\benchmarks.csv --output-dir output\analysis
```
Generates `summary.json`, `results_table.md`, `throughput_by_scenario.png`, and `latency_and_lag.png`.

---

## Publishing to GitHub Later

When you are ready to push this local repository to GitHub:
```powershell
git status
gh repo create bigdata-smart-meter --private --source=. --remote=origin --push
# Or connect an existing shared team repository:
# git remote add origin https://github.com/<owner>/<repo>.git
# git push -u origin main
```
