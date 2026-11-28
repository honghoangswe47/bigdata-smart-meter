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

## Connecting Spark (Member B) to Member A's Docker Stack
When Member A's Kafka & Elasticsearch containers are running on a shared Docker network:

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
