"""WBS 2.6.4: per-query bottleneck breakdown of the performance runs.

`benchmarks.csv` has one number per run, measured on the `meter-readings-enriched` query. But
the pipeline runs 7 streaming queries, and each one reads the Kafka topic on its own (finding 5),
so the slowest query is the real limit. This module reads each run folder that
`perf/run_scenario.sh` writes and, for every query, over the measured window only:

  rows_per_s      Kafka records the query committed per second (offset delta; Spark's num_input_rows
                  double-counts in foreachBatch queries that read the batch twice)
  keep_up         rows_per_s / offered load (simulator rate); < 0.95 means it falls behind
  batch_ms        median micro-batch duration (the trigger is 5 s; longer batches mean back-to-back work)
  lag_median      median backlog in messages: topic log-end offset (lag.jsonl) minus the offsets the
                  query had finished at that moment (last batch with start + duration <= sample time)
  lag_slope       growth of that backlog in messages per second (least squares); > 0 = growing
  behind_s        lag_median / offered load: how many seconds of data the query is behind

Plus CPU and memory of the driver container (spark-master), which the CSV leaves out.

Run on the host (stdlib only):
  python3 -m src.analysis.run_breakdown --runs-dir perf/results --output-dir output/analysis
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from typing import Any

KEEP_UP_RATIO = 0.95


def _ts(value: str) -> float:
    return datetime.fromisoformat(value.replace("Z", "+00:00")).timestamp()


def _jsonl(path: Path) -> list[dict[str, Any]]:
    if not path.exists():
        return []
    out = []
    for line in path.read_text(encoding="utf-8").splitlines():
        try:
            out.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return out


def measured_window(run_dir: Path) -> tuple[float, float] | None:
    """[start, end] of the measured window, from the lines run_scenario.sh writes to run.log."""
    text = (run_dir / "run.log").read_text(encoding="utf-8") if (run_dir / "run.log").exists() else ""
    start = re.search(r"measuring from (\S+)", text)
    end = re.search(r"measured window ends (\S+)", text)
    return (_ts(start.group(1)), _ts(end.group(1))) if start and end else None


def slope(points: list[tuple[float, float]]) -> float:
    """Least-squares slope of y over x (0 with fewer than 2 points)."""
    if len(points) < 2:
        return 0.0
    mx = statistics.mean(x for x, _ in points)
    my = statistics.mean(y for _, y in points)
    den = sum((x - mx) ** 2 for x, _ in points)
    return sum((x - mx) * (y - my) for x, y in points) / den if den else 0.0


def finished_offsets(progress: list[dict], query: str, topic: str) -> list[tuple[float, dict]]:
    """(completion time, end offsets) of each batch of `query`, sorted by completion time.

    A progress record's timestamp is the batch START; the batch's offsets are only processed
    once it has run for batch_duration_ms.
    """
    return sorted(
        (_ts(p["timestamp"]) + p.get("batch_duration_ms", 0) / 1000.0, p["end_offsets"][topic])
        for p in progress
        if p.get("query") == query and p.get("end_offsets", {}).get(topic)
    )


def committed_rate(records: list[tuple[float, dict]], start: float, end: float) -> float:
    """Records per second committed between the last batch finished by `start` and by `end`."""
    before = [r for t, r in records if t <= start]
    upto = [(t, r) for t, r in records if t <= end]
    if not before or not upto:
        return float("nan")
    total = lambda offs: sum(int(v) for v in offs.values())  # noqa: E731
    return (total(upto[-1][1]) - total(before[-1])) / (end - start)


def query_lag_series(progress: list[dict], lag: list[dict], query: str, topic: str) -> list[tuple[float, int]]:
    """(time, backlog) for one query: log-end offsets at each lag sample minus the query's offsets."""
    records = finished_offsets(progress, query, topic)
    series = []
    i, current = 0, None
    for sample in sorted(lag, key=lambda r: _ts(r["timestamp"])):
        t = _ts(sample["timestamp"])
        while i < len(records) and records[i][0] <= t:
            current = records[i][1]
            i += 1
        if current is None or not sample.get("log_end"):
            continue
        backlog = sum(max(0, int(end) - int(current.get(str(p), current.get(p, 0)))) for p, end in sample["log_end"].items())
        series.append((t, backlog))
    return series


def container_stats(stats: list[dict], start: float, end: float, name_part: str) -> tuple[float, float]:
    """Mean CPU % and memory (MB) of the containers whose name contains `name_part`
    (same parsing as perf/collect_metrics.py)."""
    units = {"KiB": 1 / 1024, "MiB": 1.0, "GiB": 1024.0, "kB": 1 / 1000, "MB": 1.0, "GB": 1000.0, "B": 1 / 1048576}

    def mem_mb(text: str) -> float:
        used = text.split("/")[0].strip()
        for unit, factor in units.items():
            if used.endswith(unit):
                return float(used[: -len(unit)]) * factor
        return float("nan")

    samples: dict[str, list[dict]] = defaultdict(list)
    for s in stats:
        if name_part in s.get("Name", "") and start <= float(s.get("sample_ts", 0)) <= end:
            samples[str(s["sample_ts"])].append(s)
    if not samples:
        return float("nan"), float("nan")
    cpu = [sum(float(x["CPUPerc"].rstrip("%")) for x in xs) for xs in samples.values()]
    mem = [sum(mem_mb(x["MemUsage"]) for x in xs) for xs in samples.values()]
    return statistics.mean(cpu), statistics.mean(mem)


def analyse_run(run_dir: Path, topic: str = "meter-readings") -> dict[str, Any] | None:
    metrics_path = run_dir / "metrics.json"
    window = measured_window(run_dir)
    if not metrics_path.exists() or window is None:
        return None
    metrics = json.loads(metrics_path.read_text(encoding="utf-8"))
    start, end = window
    offered = float(metrics.get("sim_rate_msg_s") or metrics["num_meters"])
    progress = _jsonl(run_dir / "progress.jsonl")
    lag = [r for r in _jsonl(run_dir / "lag.jsonl") if start <= _ts(r["timestamp"]) <= end]
    queries: dict[str, dict[str, Any]] = {}
    for query in sorted({p["query"] for p in progress if p.get("query")}):
        batches = [
            p for p in progress
            if p.get("query") == query and start <= _ts(p["timestamp"]) <= end and p.get("num_input_rows", 0) > 0
        ]
        rows_per_s = committed_rate(finished_offsets(progress, query, topic), start, end)
        series = query_lag_series(progress, lag, query, topic)
        lags = [b for _, b in series]
        lag_median = statistics.median(lags) if lags else float("nan")
        queries[query] = {
            "rows_per_s": round(rows_per_s, 1),
            "keep_up": round(rows_per_s / offered, 3) if offered else float("nan"),
            "batch_ms": round(statistics.median(p["batch_duration_ms"] for p in batches)) if batches else float("nan"),
            "batches": len(batches),
            "lag_median": lag_median,
            "lag_slope": round(slope([(t - start, b) for t, b in series]), 1),
            "behind_s": round(lag_median / offered, 1) if offered and lags else float("nan"),
        }
    stats = _jsonl(run_dir / "docker_stats.jsonl")
    driver_cpu, driver_mem = container_stats(stats, start, end, "spark-master")
    return {
        "run_id": run_dir.name,
        "scenario": metrics["scenario"],
        "repeat": metrics["repeat"],
        "offered_msg_s": offered,
        "driver_cpu_pct": round(driver_cpu, 1),
        "driver_mem_mb": round(driver_mem, 1),
        "queries": queries,
    }


def summarize(runs: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Median over repeats, per scenario and query; marks the slowest query of each scenario."""
    by_scenario: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in runs:
        by_scenario[r["scenario"]].append(r)
    out = []
    for scenario in sorted(by_scenario):
        items = by_scenario[scenario]
        names = sorted({q for r in items for q in r["queries"]})
        rows = []
        for q in names:
            vals = [r["queries"][q] for r in items if q in r["queries"]]

            def med(key: str) -> float:
                xs = [v[key] for v in vals if v[key] is not None and v[key] == v[key]]
                return round(statistics.median(xs), 3) if xs else float("nan")

            row = {"query": q, **{k: med(k) for k in ("rows_per_s", "keep_up", "batch_ms", "lag_median", "lag_slope", "behind_s")}}
            row["status"] = (
                "falls behind" if row["keep_up"] < KEEP_UP_RATIO or row["lag_slope"] > 0.05 * statistics.median(
                    r["offered_msg_s"] for r in items) else "keeps up"
            )
            rows.append(row)
        # Ties in behind_s are common (lag is sampled every few seconds), so batch time breaks them.
        slowest = max(rows, key=lambda r: (r["behind_s"] if r["behind_s"] == r["behind_s"] else -1, r["batch_ms"]))
        out.append(
            {
                "scenario": scenario,
                "repeats": len(items),
                "offered_msg_s": round(statistics.median(r["offered_msg_s"] for r in items), 1),
                "driver_cpu_pct": round(statistics.median(r["driver_cpu_pct"] for r in items), 1),
                "driver_mem_mb": round(statistics.median(r["driver_mem_mb"] for r in items), 1),
                "slowest_query": slowest["query"],
                "queries": rows,
            }
        )
    return out


def render_markdown(summary: list[dict[str, Any]]) -> str:
    lines = []
    for s in summary:
        lines.append(
            f"### {s['scenario']} — offered {s['offered_msg_s']:,.0f} msg/s, {s['repeats']} run(s); "
            f"driver CPU {s['driver_cpu_pct']} %, memory {s['driver_mem_mb']:,.0f} MB; slowest: `{s['slowest_query']}`"
        )
        lines.append("")
        lines.append("| Query | Rows/s | Keep-up | Batch (ms) | Median lag (msgs) | Lag growth (msgs/s) | Behind (s) | Status |")
        lines.append("|---|---:|---:|---:|---:|---:|---:|---|")
        for q in s["queries"]:
            lines.append(
                f"| `{q['query']}` | {q['rows_per_s']:,.0f} | {q['keep_up']:.2f} | {q['batch_ms']:,.0f} | "
                f"{q['lag_median']:,.0f} | {q['lag_slope']:,.0f} | {q['behind_s']} | {q['status']} |"
            )
        lines.append("")
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--runs-dir", type=Path, default=Path("perf/results"))
    parser.add_argument("--output-dir", type=Path, default=Path("output/analysis"))
    parser.add_argument("--topic", default="meter-readings")
    args = parser.parse_args()

    runs = [r for d in sorted(args.runs_dir.iterdir()) if d.is_dir() and (r := analyse_run(d, args.topic))]
    if not runs:
        raise SystemExit(f"No finished runs (metrics.json + run.log) in {args.runs_dir}")
    summary = summarize(runs)
    args.output_dir.mkdir(parents=True, exist_ok=True)
    (args.output_dir / "query_breakdown_runs.json").write_text(json.dumps(runs, indent=2), encoding="utf-8")
    (args.output_dir / "query_breakdown.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    md = render_markdown(summary)
    (args.output_dir / "query_breakdown.md").write_text(md + "\n", encoding="utf-8")
    print(md)


if __name__ == "__main__":
    main()
