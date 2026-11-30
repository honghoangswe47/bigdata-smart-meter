#!/usr/bin/env bash
# Run the analytics pipeline on the cluster: Kafka `meter-readings` -> Spark -> Elasticsearch (live) + Parquet (history).
# Creates the ES index templates and ingest pipeline first (scripts/setup_es.py, idempotent).
# Usage (from your laptop):
#   docker compose exec spark-master bash scripts/run_pipeline.sh                     # ES + Parquet, rolling anomalies
#   docker compose exec spark-master bash scripts/run_pipeline.sh --sink elasticsearch   # extra args override defaults
# Stop with Ctrl+C. Outputs: ES indices listed in docs/interface_contract.md (Interface 2).
set -euo pipefail
cd /opt/app

python3 scripts/setup_es.py --es-url "${ELASTICSEARCH_URL:-http://es01:9200}"

exec bash scripts/submit.sh src/spark_jobs/pipeline.py \
  --master spark://spark-master:7077 \
  --source kafka \
  --kafka-bootstrap "${KAFKA_BOOTSTRAP_SERVERS:-kafka:19092}" \
  --kafka-topic "${KAFKA_TOPIC:-meter-readings}" \
  --sink both \
  --output-dir output/cluster \
  --es-url "${ELASTICSEARCH_URL:-http://es01:9200}" \
  --checkpoint-dir checkpoints/cluster \
  --anomaly-mode rolling \
  "$@"
