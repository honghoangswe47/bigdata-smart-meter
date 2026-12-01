#!/usr/bin/env bash
# Run ONE performance run (WBS 2.6.3) and append one row to perf/results/benchmarks.csv.
#
# Usage (from the repo root, on the host):
#   bash perf/run_scenario.sh S1_baseline 1
#   WARMUP_S=60 MEASURE_S=120 bash perf/run_scenario.sh S1_baseline 1      # shorter dry run
#   PIPELINE_ARGS="--outputs enriched" bash perf/run_scenario.sh S2_medium_load 1
#
# Procedure: reset (fresh Spark containers, topic with P partitions, empty indices and checkpoints)
#   -> scale workers -> start pipeline (latest offsets) -> simulator at num_meters msg/s (1 s interval)
#   -> warm-up -> measured window -> collect metrics -> stop pipeline.
# Same conditions every run: Kibana stopped, ES single mode, nothing else heavy running.
set -euo pipefail
cd "$(dirname "$0")/.."

SCENARIO="${1:?usage: run_scenario.sh <scenario> <repeat>}"
REPEAT="${2:?usage: run_scenario.sh <scenario> <repeat>}"
WARMUP_S="${WARMUP_S:-60}"
MEASURE_S="${MEASURE_S:-300}"
INTERVAL_S=1                          # perf runs: one reading per meter per second -> rate = num_meters msg/s
PIPELINE_ARGS="${PIPELINE_ARGS:-}"
TOPIC="$(grep -E '^KAFKA_TOPIC=' .env | cut -d= -f2)"

row="$(grep -E "^${SCENARIO}," perf/scenarios.csv || true)"
[ -n "$row" ] || { echo "unknown scenario ${SCENARIO} (see perf/scenarios.csv)"; exit 1; }
IFS=, read -r _ METERS PARTITIONS WORKERS PROCESSES METADATA <<<"$row"

RUN_ID="${SCENARIO}-r${REPEAT}-$(date -u +%Y%m%dT%H%M%SZ)"
RUN_DIR="perf/results/${RUN_ID}"
mkdir -p "$RUN_DIR"
log() { echo "[$(date -u +%H:%M:%S)] $*" | tee -a "$RUN_DIR/run.log"; }
iso_now() { date -u +%Y-%m-%dT%H:%M:%SZ; }

log "run ${RUN_ID}: ${METERS} meters, ${PARTITIONS} partitions, ${WORKERS} worker(s), warm-up ${WARMUP_S}s, measure ${MEASURE_S}s"

# ── 1. Reset ─────────────────────────────────────────────────────────────────
docker compose up -d --wait kafka es01 >>"$RUN_DIR/reset.log" 2>&1   # wait until both are healthy
docker compose stop kibana >/dev/null 2>&1 || true
docker compose up -d --force-recreate --scale spark-worker="${WORKERS}" spark-master spark-worker >/dev/null 2>&1
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 \
  --delete --topic "$TOPIC" >/dev/null 2>&1 || true
for _ in $(seq 1 30); do
  docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --list | grep -qx "$TOPIC" || break
  sleep 1
done
docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:19092 --create \
  --topic "$TOPIC" --partitions "$PARTITIONS" --replication-factor 1 >/dev/null
docker compose run --rm -T tools python scripts/setup_es.py --es-url http://es01:9200 --recreate >>"$RUN_DIR/reset.log" 2>&1
rm -rf checkpoints/perf
for _ in $(seq 1 30); do   # wait for the workers to register
  n=$(curl -s localhost:8080/json/ | python3 -c "import json,sys; print(sum(w['state']=='ALIVE' for w in json.load(sys.stdin)['workers']))" 2>/dev/null || echo 0)
  [ "$n" -ge "$WORKERS" ] && break
  sleep 2
done
log "reset done: topic ${TOPIC} with ${PARTITIONS} partitions, ${n} worker(s) alive"

# ── 2. Pipeline (ES only, latest offsets) ────────────────────────────────────
# shellcheck disable=SC2086
docker compose exec -T -e READING_INTERVAL_SECONDS="${INTERVAL_S}" spark-master bash scripts/run_pipeline.sh \
  --kafka-offsets latest --sink elasticsearch --checkpoint-dir checkpoints/perf \
  --metadata "${METADATA}" --progress-log "/opt/app/${RUN_DIR}/progress.jsonl" ${PIPELINE_ARGS} \
  > "$RUN_DIR/pipeline.log" 2>&1 &
PIPE_PID=$!
for _ in $(seq 1 120); do [ -s "$RUN_DIR/progress.jsonl" ] && break; sleep 2; done
[ -s "$RUN_DIR/progress.jsonl" ] || { log "pipeline did not start; see $RUN_DIR/pipeline.log"; exit 1; }
log "pipeline running"

# ── 3. Load + monitors ───────────────────────────────────────────────────────
TOTAL_S=$((WARMUP_S + MEASURE_S))
docker compose run --rm -T tools python -m src.ingestion.simulator --num-meters "$METERS" --metadata "$METADATA" \
  --interval-seconds "$INTERVAL_S" --duration "$TOTAL_S" --processes "$PROCESSES" --run-id "$RUN_ID" \
  > "$RUN_DIR/simulator.log" 2>&1 &
SIM_PID=$!
docker compose run --rm -T tools python perf/lag_monitor.py --progress-log "$RUN_DIR/progress.jsonl" \
  --out "$RUN_DIR/lag.jsonl" --duration "$((TOTAL_S + 15))" > "$RUN_DIR/lag_monitor.log" 2>&1 &
LAG_PID=$!
( end=$(( $(date +%s) + TOTAL_S + 15 ))
  while [ "$(date +%s)" -lt "$end" ]; do
    ts=$(date +%s)
    docker stats --no-stream --format '{{json .}}' | grep meterstack-spark | sed "s/^{/{\"sample_ts\":${ts},/" >> "$RUN_DIR/docker_stats.jsonl"
    sleep 5
  done ) &
STATS_PID=$!

sleep "$WARMUP_S"
START="$(iso_now)"
log "measuring from ${START}"
sleep "$MEASURE_S"
END="$(iso_now)"
log "measured window ends ${END}"
wait "$SIM_PID" || log "simulator exited non-zero; see $RUN_DIR/simulator.log"
sleep 10                                   # let the last batches reach ES before reading latency
wait "$LAG_PID" "$STATS_PID" 2>/dev/null || true

# ── 4. Metrics -> CSV ────────────────────────────────────────────────────────
docker compose run --rm -T tools python perf/collect_metrics.py --run-dir "$RUN_DIR" --scenario "$SCENARIO" \
  --num-meters "$METERS" --partitions "$PARTITIONS" --workers "$WORKERS" --repeat "$REPEAT" \
  --start "$START" --end "$END" --sim-summary "perf/ground_truth/${RUN_ID}.summary.json" \
  --csv perf/results/benchmarks.csv 2>/dev/null | tail -1 | tee -a "$RUN_DIR/run.log"

# ── 5. Stop the pipeline ─────────────────────────────────────────────────────
docker compose restart spark-master >/dev/null 2>&1
kill "$PIPE_PID" 2>/dev/null || true
log "done: row appended to perf/results/benchmarks.csv"
