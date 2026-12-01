#!/usr/bin/env bash
# Submit a PySpark app (path relative to the repo root) to the Spark cluster,
# with the Kafka and Elasticsearch connectors and the repo on the executors' PYTHONPATH.
# Usage (from your laptop):
#   docker compose exec spark-master bash scripts/submit.sh scripts/smoke_stream.py
#   docker compose exec spark-master bash scripts/submit.sh src/spark_jobs/pipeline.py --source kafka ...
set -euo pipefail

APP="${1:?usage: submit.sh <path/to/app.py> [args...]}"
shift

exec /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.sql.shuffle.partitions="${SPARK_SHUFFLE_PARTITIONS:-6}" \
  --conf spark.executorEnv.PYTHONPATH=/opt/app:/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip \
  --conf spark.sql.session.timeZone=UTC \
  --packages "${SPARK_PACKAGES}" \
  --exclude-packages "${SPARK_EXCLUDE_PACKAGES}" \
  "/opt/app/${APP}" "$@"
