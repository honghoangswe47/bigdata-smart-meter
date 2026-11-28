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
import statistics
from collections import defaultdict
from pathlib import Path
from typing import Any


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
                }
            )
    if not rows:
        raise ValueError(f"No benchmark rows found in {csv_path}")
    return rows


def summarize_benchmarks(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate repeated runs by scenario using median (per WBS risk mitigation)."""
    grouped: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for r in rows:
        grouped[r["scenario"]].append(r)

    summaries: list[dict[str, Any]] = []
    for scenario, items in grouped.items():
        first = items[0]
        med_tp = round(statistics.median(x["throughput_msg_s"] for x in items), 2)
        med_lat = round(statistics.median(x["e2e_latency_ms"] for x in items), 2)
        med_lag = round(statistics.median(x["consumer_lag"] for x in items), 2)
        med_cpu = round(statistics.median(x["cpu_pct"] for x in items), 1)
        med_mem = round(statistics.median(x["mem_mb"] for x in items), 1)

        flags: list[str] = []
        if med_lag > 1000:
            flags.append("growing_consumer_lag")
        if med_lat > 5000:
            flags.append("high_e2e_latency")
        if med_cpu >= 85.0:
            flags.append("cpu_saturated")
        if med_mem >= 6144.0:
            flags.append("memory_pressure")

        summaries.append(
            {
                "scenario": scenario,
                "num_meters": first["num_meters"],
                "partitions": first["partitions"],
                "workers": first["workers"],
                "repeats": len(items),
                "median_throughput_msg_s": med_tp,
                "median_e2e_latency_ms": med_lat,
                "median_consumer_lag": med_lag,
                "median_cpu_pct": med_cpu,
                "median_mem_mb": med_mem,
                "bottleneck_flags": flags or ["healthy"],
            }
        )

    summaries.sort(key=lambda s: (s["num_meters"], s["partitions"], s["workers"]))
    return summaries


def render_markdown_table(summaries: list[dict[str, Any]]) -> str:
    header = (
        "| Scenario | Meters | Partitions | Workers | Runs | Median Throughput (msg/s) | "
        "Median Latency (ms) | Median Lag | CPU (%) | Mem (MB) | Diagnosis |\n"
        "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|"
    )
    lines = [header]
    for s in summaries:
        lines.append(
            f"| {s['scenario']} | {s['num_meters']} | {s['partitions']} | {s['workers']} | "
            f"{s['repeats']} | {s['median_throughput_msg_s']} | {s['median_e2e_latency_ms']} | "
            f"{s['median_consumer_lag']} | {s['median_cpu_pct']} | {s['median_mem_mb']} | "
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

    fig1, ax1 = plt.subplots(figsize=(8, 4.5))
    ax1.bar(labels, tp)
    ax1.set_title("Median Streaming Throughput by Scenario (3 repeats)")
    ax1.set_ylabel("Messages / second")
    ax1.tick_params(axis="x", rotation=20)
    fig1.tight_layout()
    p1 = output_dir / "throughput_by_scenario.png"
    fig1.savefig(p1, dpi=150)
    plt.close(fig1)
    created.append(p1)

    fig2, ax2 = plt.subplots(figsize=(8, 4.5))
    ax2.plot(labels, lat, marker="o", label="End-to-end latency (ms)")
    ax2.set_ylabel("Latency (ms)")
    ax2.tick_params(axis="x", rotation=20)
    ax2b = ax2.twinx()
    ax2b.plot(labels, lag, marker="s", linestyle="--", color="tab:red", label="Consumer lag (msgs)")
    ax2b.set_ylabel("Consumer lag (messages)")
    ax2.set_title("Median Latency & Consumer Lag Across Scenarios")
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
    args = parser.parse_args()

    rows = load_benchmark_csv(args.input_csv)
    summaries = summarize_benchmarks(rows)
    args.output_dir.mkdir(parents=True, exist_ok=True)

    (args.output_dir / "summary.json").write_text(json.dumps(summaries, indent=2), encoding="utf-8")
    md = render_markdown_table(summaries)
    (args.output_dir / "results_table.md").write_text(md + "\n", encoding="utf-8")
    charts = save_charts(summaries, args.output_dir)

    print(md)
    for c in charts:
        print(f"Saved chart: {c}")


if __name__ == "__main__":
    main()
