#!/usr/bin/env bash
# Run the full performance campaign: every scenario in perf/scenarios.csv, REPEATS times each.
#
# Usage (from the repo root, on the host):
#   bash perf/run_campaign.sh                 # 3 repeats, about 2.5 hours
#   REPEATS=1 bash perf/run_campaign.sh       # one pass
#
# Repeats are interleaved (all scenarios for repeat 1, then repeat 2, ...) so a slow drift in
# the laptop's state (heat, background work) spreads over every scenario instead of one.
# A failed run is logged and skipped; rerun it later with perf/run_scenario.sh <scenario> <repeat>.
# Don't use the laptop for anything heavy while it runs.
set -uo pipefail
cd "$(dirname "$0")/.."

REPEATS="${REPEATS:-3}"
LOG=perf/results/campaign.log
scenarios=$(tail -n +2 perf/scenarios.csv | cut -d, -f1)

echo "[$(date -u +%H:%M:%S)] campaign start: $(echo $scenarios | wc -w | tr -d ' ') scenarios x ${REPEATS} repeats" | tee -a "$LOG"
for repeat in $(seq 1 "$REPEATS"); do
  for scenario in $scenarios; do
    if bash perf/run_scenario.sh "$scenario" "$repeat"; then
      echo "[$(date -u +%H:%M:%S)] ok   ${scenario} r${repeat}" | tee -a "$LOG"
    else
      echo "[$(date -u +%H:%M:%S)] FAIL ${scenario} r${repeat}" | tee -a "$LOG"
    fi
  done
done
docker compose up -d kibana >/dev/null 2>&1 || true
echo "[$(date -u +%H:%M:%S)] campaign done" | tee -a "$LOG"
