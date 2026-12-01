"""WBS 2.6.4: Benchmark results aggregation (median of 3 repeats), bottleneck analysis, and charts.

Ingests performance CSV output produced by Member A's benchmark runs (WBS 2.6.3):
  scenario,num_meters,partitions,workers,repeat,throughput_msg_s,e2e_latency_ms,consumer_lag,cpu_pct,mem_mb
Computes robust medians per scenario, detects likely bottlenecks, outputs a Markdown
results table for the Final Report (WBS 2.7.1), and generates matplotlib figures.
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any


# Bottleneck thresholds. With a 5 s trigger, a healthy query is about one trigger of data
# behind and its latency is a few seconds, so both limits are 2 triggers.
TRIGGER_SECONDS = 5.0
KEEP_UP_RATIO = 0.95           # processed / offered below this: the pipeline falls behind
CPU_SATURATED_RATIO = 0.85     # worker CPU / (workers x cores x 100 %)
MEM_PRESSURE_RATIO = 0.90      # worker container memory / (workers x per-worker budget)
# Docker counts the whole worker JVM and page cache, not only the 2 GB executor heap
# (SPARK_WORKER_MEMORY), so the budget per worker is the heap plus about 1 GB.
WORKER_BUDGET_MB = 3072.0


def _optional_float(value: Any) -> float | None:
    try:
        v = float(value)
    except (TypeError, ValueError):
        return None
    return None if v != v else v  # NaN -> None


def load_benchmark_csv(csv_path: Path) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    with csv_path.open("r", encoding="utf-8", newline="") as fh:
        for row in csv.DictReader(fh):
            rows.append(
                {
                    "scenario": row["scenario"].strip(),
                    "num_meters": int(row["num_meters"]),
                    "partitions": int(row["partitions"]),
                    "workers": int(row["workers"]),
                    "repeat": int(row["repeat"]),
                    "throughput_msg_s": float(row["throughput_msg_s"]),
                    "e2e_latency_ms": float(row["e2e_latency_ms"]),
                    "consumer_lag": float(row["consumer_lag"]),
                    "cpu_pct": float(row.get("cpu_pct", 0.0) or 0.0),
                    "mem_mb": float(row.get("mem_mb", 0.0) or 0.0),
                    # Extras written by perf/collect_metrics.py (absent in older CSVs).
                    "sim_rate_msg_s": _optional_float(row.get("sim_rate_msg_s")),
                    "e2e_latency_p95_ms": _optional_float(row.get("e2e_latency_p95_ms")),
                }
            )
    if not rows:
        raise ValueError(f"No benchmark rows found in {csv_path}")
    return rows


def summarize_benchmarks(
    rows: list[dict[str, Any]], worker_cores: int = 2, worker_memory_mb: float = WORKER_BUDGET_MB
) -> list[dict[str, Any]]:
    """Aggregate repeated runs by scenario using median (per WBS risk mitigation).

    Flags compare each scenario with its own offered load and resources: `falls_behind` when the
    processed rate is below 95 % of the simulator's rate, `backlog_over_2_triggers` when the median
    lag is more than 10 s of data, `high_e2e_latency` above 10 s, `cpu_saturated` /
    `memory_pressure` against the workers' cores (.env SPARK_WORKER_CORES; Docker reports CPU as % of
    one core) and a per-worker memory budget.
    """
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        grouped[r["scenario"]].append(r)

    summaries: list[dict[str, Any]] = []
    for scenario, items in grouped.items():
        first = items[0]
        med_tp = round(statistics.median(x["throughput_msg_s"] for x in items), 2)
        med_lat = round(statistics.median(x["e2e_latency_ms"] for x in items), 2)
        med_lag = round(statistics.median(x["consumer_lag"] for x in items), 2)
        p95s = [x["e2e_latency_p95_ms"] for x in items if x.get("e2e_latency_p95_ms") is not None]
        med_p95 = round(statistics.median(p95s), 2) if p95s else None
        med_cpu = round(statistics.median(x["cpu_pct"] for x in items), 1)
        med_mem = round(statistics.median(x["mem_mb"] for x in items), 1)

        rates = [x["sim_rate_msg_s"] for x in items if x.get("sim_rate_msg_s")]
        offered = statistics.median(rates) if rates else float(first["num_meters"])  # 1 msg/s per meter
        behind_s = med_lag / offered if offered else 0.0
        keep_up = med_tp / offered if offered else 1.0
        workers = max(1, first["workers"])

        flags: list[str] = []
        if keep_up < KEEP_UP_RATIO:
            flags.append("falls_behind")
        if behind_s > 2 * TRIGGER_SECONDS:
            flags.append("backlog_over_2_triggers")
        if med_lat > 2 * TRIGGER_SECONDS * 1000:
            flags.append("high_e2e_latency")
        if med_cpu >= CPU_SATURATED_RATIO * workers * worker_cores * 100:
            flags.append("cpu_saturated")
        if med_mem >= MEM_PRESSURE_RATIO * workers * worker_memory_mb:
            flags.append("memory_pressure")

        summaries.append(
            {
                "scenario": scenario,
                "num_meters": first["num_meters"],
                "partitions": first["partitions"],
                "workers": first["workers"],
                "repeats": len(items),
                "offered_msg_s": round(offered, 1),
                "keep_up_ratio": round(keep_up, 3),
                "median_throughput_msg_s": med_tp,
                "median_e2e_latency_ms": med_lat,
                "median_e2e_latency_p95_ms": med_p95,
                "median_consumer_lag": med_lag,
                "behind_s": round(behind_s, 1),
                "median_cpu_pct": med_cpu,
                "median_mem_mb": med_mem,
                "bottleneck_flags": flags or ["healthy"],
            }
        )

    summaries.sort(key=lambda s: (s["num_meters"], s["partitions"], s["workers"]))
    return summaries


def render_markdown_table(summaries: list[dict[str, Any]]) -> str:
    header = (
        "| Scenario | Meters | Partitions | Workers | Runs | Offered (msg/s) | Processed (msg/s) | Keep-up | "
        "Latency p50 (ms) | Lag (msgs) | Behind (s) | Worker CPU (%) | Worker mem (MB) | Diagnosis |\n"
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
    )
    lines = [header]
    for s in summaries:
        lines.append(
            f"| {s['scenario']} | {s['num_meters']} | {s['partitions']} | {s['workers']} | "
            f"{s['repeats']} | {s['offered_msg_s']:,.0f} | {s['median_throughput_msg_s']:,.0f} | {s['keep_up_ratio']:.2f} | "
            f"{s['median_e2e_latency_ms']:,.0f} | {s['median_consumer_lag']:,.0f} | {s['behind_s']} | "
            f"{s['median_cpu_pct']} | {s['median_mem_mb']:,.0f} | "
            f"{', '.join(s['bottleneck_flags'])} |"
        )
    return "\n".join(lines)


def save_charts(summaries: list[dict[str, Any]], output_dir: Path) -> list[Path]:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    output_dir.mkdir(parents=True, exist_ok=True)
    labels = [s["scenario"] for s in summaries]
    tp = [s["median_throughput_msg_s"] for s in summaries]
    lat = [s["median_e2e_latency_ms"] for s in summaries]
    lag = [s["median_consumer_lag"] for s in summaries]

    created: list[Path] = []

    offered = [s.get("offered_msg_s", 0.0) for s in summaries]
    x = list(range(len(labels)))
    fig1, ax1 = plt.subplots(figsize=(8, 4.5))
    ax1.bar([i - 0.2 for i in x], offered, width=0.4, label="Offered (simulator)", color="#9db4d0")
    ax1.bar([i + 0.2 for i in x], tp, width=0.4, label="Processed (enriched query)", color="#2f5d8a")
    ax1.set_xticks(x, labels)
    ax1.legend()
    ax1.set_title("Offered vs processed throughput by scenario (median of repeats)")
    ax1.set_ylabel("Messages / second")
    ax1.tick_params(axis="x", rotation=20)
    fig1.tight_layout()
    p1 = output_dir / "throughput_by_scenario.png"
    fig1.savefig(p1, dpi=150)
    plt.close(fig1)
    created.append(p1)

    # Two panels with axes from 0 (a twin axis with a cut y-range overstated the differences).
    p95 = [s.get("median_e2e_latency_p95_ms") or 0.0 for s in summaries]
    behind = [s["behind_s"] for s in summaries]
    fig2, (ax2, ax2b) = plt.subplots(1, 2, figsize=(11, 4.5))
    ax2.bar([i - 0.2 for i in x], [v / 1000 for v in lat], width=0.4, label="p50", color="#2f5d8a")
    ax2.bar([i + 0.2 for i in x], [v / 1000 for v in p95], width=0.4, label="p95", color="#9db4d0")
    ax2.axhline(TRIGGER_SECONDS, color="grey", linestyle=":", linewidth=1, label=f"trigger ({TRIGGER_SECONDS} s)")
    ax2.set_xticks(x, labels)
    ax2.set_ylabel("Seconds")
    ax2.set_title("End-to-end latency (Kafka -> Elasticsearch)")
    ax2.legend()
    ax2b.bar(x, behind, width=0.5, color="#c0504d")
    ax2b.axhline(TRIGGER_SECONDS, color="grey", linestyle=":", linewidth=1)
    for i, (b, l) in enumerate(zip(behind, lag)):
        ax2b.annotate(f"{l:,.0f} msgs", (i, b), ha="center", va="bottom", fontsize=8)
    ax2b.set_xticks(x, labels)
    ax2b.set_ylabel("Seconds of data")
    ax2b.set_title("Consumer lag (median backlog / offered rate)")
    for ax in (ax2, ax2b):
        ax.set_ylim(bottom=0)
        ax.tick_params(axis="x", rotation=20)
    fig2.suptitle("Median of 3 repeats per scenario")
    fig2.tight_layout()
    p2 = output_dir / "latency_and_lag.png"
    fig2.savefig(p2, dpi=150)
    plt.close(fig2)
    created.append(p2)

    return created


def main() -> None:
    parser = argparse.ArgumentParser(description="WBS 2.6.4: Analyze performance benchmark CSV.")
    parser.add_argument("--input-csv", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, default=Path("output/analysis"))
    parser.add_argument("--worker-cores", type=int, default=int(os.getenv("SPARK_WORKER_CORES", "2")))
    parser.add_argument("--worker-memory-mb", type=float, default=WORKER_BUDGET_MB)
    parser.add_argument("--runs-dir", type=Path, default=None,
                        help="Also write the per-query breakdown from these run folders (src/analysis/run_breakdown.py)")
    args = parser.parse_args()

    rows = load_benchmark_csv(args.input_csv)
    summaries = summarize_benchmarks(rows, args.worker_cores, args.worker_memory_mb)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    (args.output_dir / "summary.json").write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    md = render_markdown_table(summaries)
    (args.output_dir / "results_table.md").write_text(md + "\n", encoding="utf-8")
    charts = save_charts(summaries, args.output_dir)

    print(md)
    for c in charts:
        print(f"Saved chart: {c}")
    if args.runs_dir is not None:
        from src.analysis import run_breakdown

        runs = [r for d in sorted(args.runs_dir.iterdir()) if d.is_dir() and (r := run_breakdown.analyse_run(d))]
        breakdown = run_breakdown.summarize(runs)
        (args.output_dir / "query_breakdown.json").write_text(json.dumps(breakdown, indent=2), encoding="utf-8")
        (args.output_dir / "query_breakdown.md").write_text(run_breakdown.render_markdown(breakdown) + "\n",
                                                             encoding="utf-8")
        print(f"Saved per-query breakdown for {len(runs)} run(s): {args.output_dir / 'query_breakdown.md'}")


if __name__ == "__main__":
    main()
