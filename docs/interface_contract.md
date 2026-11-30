# Member A <-> Member B Interface Contract

Member A (Platform & Ingestion) and Member B (Stream Analytics) meet at exactly **two interfaces**: the Kafka input topic and the output indices/Parquet datasets.

## Interface 1 — Input Kafka Topic (`meter-readings`)
- **Topic name:** `meter-readings`
- **Partition key:** `meter_id` (UTF-8 string)
- **Value encoding:** UTF-8 JSON object:

```json
{
  "meter_id": "MTR-00042",
  "timestamp": "2026-11-20T19:05:00Z",
  "kWh": 1.842,
  "voltage": 239.4,
  "district": "D2"
}
```

| Field | Type | Required | Valid Range (WBS 2.4.1) |
|---|---|---|---|
| `meter_id` | string | Yes | Non-empty string |
| `timestamp` | string (ISO-8601 UTC) | Yes | Parseable timestamp, year >= 2020 |
| `kWh` | double | Yes | Finite, `0.0 <= kWh <= 500.0` (lowercase `kwh` also accepted as fallback) |
| `voltage` | double | Yes | Finite, `100.0 <= voltage <= 300.0` (normal band `207–253V`; outside triggers anomaly) |
| `district` | string | Yes | Non-empty string (e.g. `D1`–`D6`) |

## Static Meter Metadata (`data/metadata/meters_metadata.csv`)
Shared by A's simulator and B's stream-static join (WBS 2.4.4):

| Column | Type | Example |
|---|---|---|
| `meter_id` | string | `MTR-00042` |
| `district` | string | `D2` |
| `customer_type` | string | `residential` \| `commercial` \| `industrial` |
| `contract_capacity_kw` | double | `10.0` |
| `tariff_group` | string | `R1_TIERED` \| `C1_TOU` \| `I1_DEMAND` |

## Interface 2 — Output Datasets / Elasticsearch Indices (WBS 2.4.6)

| Dataset / ES Index | Producer Stage | Key Fields |
|---|---|---|
| `meter-readings-enriched` | 2.4.1 + 2.4.4 | `meter_id`, `event_time`, `kwh`, `voltage`, `district`, `customer_type`, `contract_capacity_kw`, `tariff_group`, `metadata_matched`, `hour_of_day`, `ingested_at` |
| `meter-readings-sampled` | 2.4.2 | Same as enriched + `sample_method`, `sample_rate` |
| `meter-window-aggregates` | 2.4.3 | `window_start`, `window_end`, `meter_id`, `district`, `customer_type`, `total_kwh`, `avg_kwh`, `max_kwh`, `min_kwh`, `avg_voltage`, `min_voltage`, `max_voltage`, `reading_count` |
| `district-window-aggregates` | 2.4.3 | `window_start`, `window_end`, `district`, `total_kwh`, `avg_kwh`, `max_reading_kwh`, `avg_voltage`, `active_meters`, `reading_count` |
| `meter-anomaly-alerts` | 2.4.5 | `meter_id`, `district`, `customer_type`, `event_time`, `kwh`, `voltage`, `expected_kwh`, `expected_std`, `baseline_source`, `anomaly_type`, `severity`, `z_score`, `reason`, `detected_at` |
| `meter-readings-invalid` | 2.4.1 | `raw_value`, `meter_id`, `raw_timestamp`, `invalid_reason`, `ingested_at` |

## Connecting Spark (Member B) to the Docker stack

The pipeline runs on the shared stack (`compose.yaml`). Inside containers the addresses are
`kafka:19092` and `http://es01:9200`; from a laptop they are `localhost:9092` and `http://localhost:9200`.
`config.py` and `pipeline.py` read `KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_TOPIC`, `ELASTICSEARCH_URL`
and `SPARK_MASTER` from the environment, which `compose.yaml` sets.

```bash
docker compose up -d
docker compose exec spark-master bash scripts/run_pipeline.sh            # Kafka -> Spark cluster -> Elasticsearch
```

`scripts/run_pipeline.sh` wraps `scripts/submit.sh`, which adds the Kafka and Elasticsearch connectors
(`SPARK_PACKAGES`, `SPARK_EXCLUDE_PACKAGES` in `.env`) and puts the repo on the executors' `PYTHONPATH`.

## Open contract decisions (agree at the next sync)

| # | Decision | Recommendation | Who changes what |
|---|---|---|---|
| C1 | What `kWh` means | Energy consumed **in the reading interval**. Simulator sends one reading per meter every `READING_INTERVAL_SECONDS` (shared `.env` value), with `kWh = hourly_profile_kWh × interval / 3600 × noise`. | A: simulator. B: scale profile baselines and the zero-drop thresholds by the same factor (today they assume hourly values). |
| C2 | Producer timestamp for latency | Use the Kafka record timestamp (set by the producer at send time). Spark keeps it as `kafka_timestamp`; an ES ingest pipeline adds `indexed_at`. End-to-end latency = `indexed_at − kafka_timestamp`. | B: keep Kafka `timestamp` in `read_raw_stream` and the enriched output. A: ingest pipeline + latency query. |
| C3 | Document ids in Elasticsearch | Deterministic `_id`: readings `meter_id:event_time`, windows `meter_id:window_start` or `district:window_start`, alerts `meter_id:event_time:anomaly_type`. Window updates then overwrite instead of duplicating. | A: sink (WBS 2.4.6). |
| C4 | Field types | Index templates map ids, `district`, `customer_type`, `anomaly_type`, `severity` as `keyword`; times as `date`. | A: `kibana/index_templates/` (WBS 2.5.1). |
| C5 | Benchmark CSV columns (2.6.3 → 2.6.4) | `scenario,num_meters,partitions,workers,repeat,throughput_msg_s,e2e_latency_ms,consumer_lag,cpu_pct,mem_mb`, as read by `src/analysis/analyze_results.py`. | A: perf harness writes exactly these. |
| C6 | Meter population | Simulator reads `data/metadata/meters_metadata.csv`; regenerate it with `--num-meters 10000` for S5 so every simulated meter has metadata. Districts D1–D6. | A and B. |
