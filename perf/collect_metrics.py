"""Turn one performance run into one row of perf/results/benchmarks.csv (WBS 2.6.3 -> 2.6.4).

Inputs in --run-dir (written by perf/run_scenario.sh):
  progress.jsonl      Spark StreamingQueryProgress events (src/monitoring/progress_listener.py)
  lag.jsonl           consumer-lag samples (perf/lag_monitor.py)
  docker_stats.jsonl  `docker stats` samples of the Spark worker containers
Plus Elasticsearch, for end-to-end latency = indexed_at − kafka_timestamp (decision C2).

Only the measured window [--start, --end] counts (warm-up excluded).
Columns (decision C5, read by src/analysis/analyze_results.py), then extras:
  scenario,num_meters,partitions,workers,repeat,throughput_msg_s,e2e_latency_ms,consumer_lag,cpu_pct,mem_mb,
  e2e_latency_p95_ms,consumer_lag_max,spark_to_es_p50_ms,sim_rate_msg_s,batches,latency_source,run_id
"""
from __future__ import annotations

import argparse
import csv
import json
import math
import statistics
from datetime import datetime
from pathlib import Path
from typing import Any

C5_COLUMNS = ["scenario", "num_meters", "partitions", "workers", "repeat", "throughput_msg_s",
              "e2e_latency_ms", "consumer_lag", "cpu_pct", "mem_mb"]
EXTRA_COLUMNS = ["e2e_latency_p95_ms", "consumer_lag_max", "spark_to_es_p50_ms", "sim_rate_msg_s",
                 "batches", "latency_source", "run_id"]
NAN = float("nan")


def parse_ts(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def read_jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    rows = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            rows.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return rows


def throughput(progress: list[dict], query: str, start: float, end: float) -> tuple[float, int]:
    """Rows read by `query` in batches that ended inside the window, per second of window."""
    batches = [p for p in progress if p.get("query") == query and p.get("timestamp")
               and start <= parse_ts(p["timestamp"]) <= end and p.get("num_input_rows", 0) > 0]
    rows = sum(int(p["num_input_rows"]) for p in batches)
    return (rows / (end - start) if end > start else NAN), len(batches)


def lag_stats(lag: list[dict], start: float, end: float) -> tuple[float, float]:
    vals = [r["lag"] for r in lag if r.get("lag") is not None and start <= parse_ts(r["timestamp"]) <= end]
    return (statistics.median(vals), max(vals)) if vals else (NAN, NAN)


def parse_mem_mb(text: str) -> float:
    used = text.split("/")[0].strip()
    units = {"KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0, "kB": 1 / 1000, "MB": 1.0, "GB": 1000.0, "B": 1 / 1048576}
    for unit, factor in units.items():
        if used.endswith(unit):
            return float(used[: -len(unit)]) * factor
    return NAN


def resource_stats(stats: list[dict], start: float, end: float, name_filter: str = "spark-worker") -> tuple[float, float]:
    """Mean over samples of the summed CPU % and memory of all matching containers."""
    by_sample: dict[str, list[dict]] = {}
    for s in stats:
        if name_filter in s.get("Name", "") and start <= float(s.get("sample_ts", 0)) <= end:
            by_sample.setdefault(str(s["sample_ts"]), []).append(s)
    if not by_sample:
        return NAN, NAN
    cpu = [sum(float(x["CPUPerc"].rstrip("%")) for x in xs) for xs in by_sample.values()]
    mem = [sum(parse_mem_mb(x["MemUsage"]) for x in xs) for xs in by_sample.values()]
    return statistics.mean(cpu), statistics.mean(mem)


def es_latency(es_url: str, index: str, start: float, end: float) -> tuple[float, float, float, str]:
    """(p50, p95) of indexed_at − kafka_timestamp, plus p50 of indexed_at − ingested_at (Spark->ES only)."""
    import requests

    def pct(field_a: str, field_b: str) -> tuple[float, float] | None:
        body = {
            "size": 0,
            "query": {"bool": {"filter": [
                {"range": {"indexed_at": {"gte": int(start * 1000), "lte": int(end * 1000), "format": "epoch_millis"}}},
                {"exists": {"field": field_b}},
            ]}},
            "runtime_mappings": {"lat_ms": {"type": "long", "script": {"source":
                f"if (doc['{field_a}'].size()>0 && doc['{field_b}'].size()>0) "
                f"emit(doc['{field_a}'].value.toInstant().toEpochMilli() - doc['{field_b}'].value.toInstant().toEpochMilli());"}}},
            "aggs": {"p": {"percentiles": {"field": "lat_ms", "percents": [50, 95]}}},
        }
        r = requests.post(f"{es_url.rstrip('/')}/{index}/_search", json=body, timeout=60)
        if r.status_code != 200 or r.json()["hits"]["total"]["value"] == 0:
            return None
        values = r.json()["aggregations"]["p"]["values"]
        return values.get("50.0") or NAN, values.get("95.0") or NAN

    e2e = pct("indexed_at", "kafka_timestamp")
    spark_es = pct("indexed_at", "ingested_at")
    if e2e:
        return e2e[0], e2e[1], spark_es[0] if spark_es else NAN, "kafka_timestamp"
    return NAN, NAN, spark_es[0] if spark_es else NAN, "unavailable (no kafka_timestamp; Spark->ES only)"


def fmt(v: Any) -> Any:
    if isinstance(v, float):
        return "nan" if math.isnan(v) else round(v, 2)
    return v


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--run-dir", type=Path, required=True)
    parser.add_argument("--scenario", required=True)
    parser.add_argument("--num-meters", type=int, required=True)
    parser.add_argument("--partitions", type=int, required=True)
    parser.add_argument("--workers", type=int, required=True)
    parser.add_argument("--repeat", type=int, required=True)
    parser.add_argument("--start", required=True, help="Measured window start (ISO-8601 UTC)")
    parser.add_argument("--end", required=True, help="Measured window end (ISO-8601 UTC)")
    parser.add_argument("--csv", type=Path, default=Path("perf/results/benchmarks.csv"))
    parser.add_argument("--query", default="meter-readings-enriched")
    parser.add_argument("--es-url", default="http://es01:9200")
    parser.add_argument("--index", default="meter-readings-enriched")
    parser.add_argument("--sim-summary", type=Path, default=None)
    args = parser.parse_args()

    start, end = parse_ts(args.start), parse_ts(args.end)
    tp, batches = throughput(read_jsonl(args.run_dir / "progress.jsonl"), args.query, start, end)
    lag_med, lag_max = lag_stats(read_jsonl(args.run_dir / "lag.jsonl"), start, end)
    cpu, mem = resource_stats(read_jsonl(args.run_dir / "docker_stats.jsonl"), start, end)
    p50, p95, spark_es, source = es_latency(args.es_url, args.index, start, end)
    sim_rate = NAN
    if args.sim_summary and args.sim_summary.exists():
        sim_rate = float(json.loads(args.sim_summary.read_text())["achieved_rate_msg_s"])

    row = {
        "scenario": args.scenario, "num_meters": args.num_meters, "partitions": args.partitions,
        "workers": args.workers, "repeat": args.repeat, "throughput_msg_s": tp, "e2e_latency_ms": p50,
        "consumer_lag": lag_med, "cpu_pct": cpu, "mem_mb": mem, "e2e_latency_p95_ms": p95,
        "consumer_lag_max": lag_max, "spark_to_es_p50_ms": spark_es, "sim_rate_msg_s": sim_rate,
        "batches": batches, "latency_source": source, "run_id": args.run_dir.name,
    }
    args.csv.parent.mkdir(parents=True, exist_ok=True)
    new_file = not args.csv.exists() or args.csv.stat().st_size == 0
    with args.csv.open("a", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(fh, fieldnames=C5_COLUMNS + EXTRA_COLUMNS)
        if new_file:
            writer.writeheader()
        writer.writerow({k: fmt(v) for k, v in row.items()})
    (args.run_dir / "metrics.json").write_text(json.dumps({k: fmt(v) for k, v in row.items()}, indent=2))
    print(json.dumps({k: fmt(v) for k, v in row.items()}))


if __name__ == "__main__":
    main()
