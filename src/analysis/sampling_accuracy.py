"""Requirement Q4: how well does the hash-by-meter sample represent full-fleet load?

For each (window, district), the sampled total is scaled up by 1 / sample_rate and
compared with the full total from the enriched readings:

    estimate = sampled_kwh / sample_rate
    error %  = (estimate - full_kwh) / full_kwh x 100

Inputs are the pipeline's Parquet outputs `meter-readings-enriched` and
`meter-readings-sampled` (row-level, so windows are recomputed here in batch).

Run (inside the Spark image):
  python3 -m src.analysis.sampling_accuracy --output-dir output --window-duration "5 minutes"
"""

from __future__ import annotations

import argparse
import json
import statistics
from pathlib import Path
from typing import Any, Mapping


def sampling_errors(
    full_totals: Mapping[tuple[Any, str], float],
    sampled_totals: Mapping[tuple[Any, str], float],
    sample_rate: float,
) -> list[dict[str, Any]]:
    """Per (window_start, district) comparison of scaled-up sample vs full total."""
    if not (0.0 < sample_rate <= 1.0):
        raise ValueError(f"sample_rate must be in (0, 1], got {sample_rate}")
    rows: list[dict[str, Any]] = []
    for key in sorted(full_totals, key=lambda k: (str(k[0]), k[1])):
        full = float(full_totals[key])
        sampled = float(sampled_totals.get(key, 0.0))
        estimate = sampled / sample_rate
        error_pct = (estimate - full) / full * 100.0 if full > 0 else None
        rows.append(
            {
                "window_start": str(key[0]),
                "district": key[1],
                "full_kwh": round(full, 6),
                "sampled_kwh": round(sampled, 6),
                "estimate_kwh": round(estimate, 6),
                "error_pct": None if error_pct is None else round(error_pct, 2),
            }
        )
    return rows


def summarize(rows: list[dict[str, Any]], sample_rate: float) -> dict[str, Any]:
    """Fleet-level and per-district error summary."""
    errors = [abs(r["error_pct"]) for r in rows if r["error_pct"] is not None]
    full_total = sum(r["full_kwh"] for r in rows)
    est_total = sum(r["estimate_kwh"] for r in rows)
    by_district: dict[str, list[float]] = {}
    for r in rows:
        if r["error_pct"] is not None:
            by_district.setdefault(r["district"], []).append(abs(r["error_pct"]))
    return {
        "sample_rate": sample_rate,
        "windows_x_districts": len(rows),
        "fleet_error_pct": round((est_total - full_total) / full_total * 100.0, 2) if full_total else None,
        "mean_abs_error_pct": round(statistics.mean(errors), 2) if errors else None,
        "median_abs_error_pct": round(statistics.median(errors), 2) if errors else None,
        "max_abs_error_pct": round(max(errors), 2) if errors else None,
        "mean_abs_error_pct_by_district": {d: round(statistics.mean(v), 2) for d, v in sorted(by_district.items())},
    }


def load_window_totals(output_dir: Path, window_duration: str):
    """Recompute per-window district totals from Parquet with Spark."""
    from pyspark.sql import SparkSession, functions as F

    spark = (
        SparkSession.builder.appName("sampling-accuracy")
        .master("local[1]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")

    def totals(path: Path) -> dict[tuple[Any, str], float]:
        df = spark.read.parquet(str(path))
        agg = df.groupBy(F.window("event_time", window_duration).alias("w"), "district").agg(
            F.sum("kwh").alias("kwh")
        )
        return {(r["w"]["start"], r["district"]): r["kwh"] for r in agg.collect()}

    sampled_df = spark.read.parquet(str(output_dir / "meter-readings-sampled"))
    rate_row = sampled_df.select("sample_rate").where("sample_rate IS NOT NULL").limit(1).collect()
    sample_rate = float(rate_row[0][0]) if rate_row else None
    return (
        totals(output_dir / "meter-readings-enriched"),
        totals(output_dir / "meter-readings-sampled"),
        sample_rate,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Q4: accuracy of the hash-by-meter sample.")
    parser.add_argument("--output-dir", type=Path, default=Path("output"))
    parser.add_argument("--window-duration", default="5 minutes")
    parser.add_argument("--sample-rate", type=float, default=None, help="Override; default read from data.")
    parser.add_argument("--json-out", type=Path, default=None)
    args = parser.parse_args()

    full, sampled, rate = load_window_totals(args.output_dir, args.window_duration)
    rate = args.sample_rate or rate
    if not rate:
        raise SystemExit("No sample_rate found; pass --sample-rate")
    rows = sampling_errors(full, sampled, rate)
    summary = summarize(rows, rate)
    print(json.dumps(summary, indent=2))
    if args.json_out:
        args.json_out.parent.mkdir(parents=True, exist_ok=True)
        args.json_out.write_text(json.dumps({"summary": summary, "rows": rows}, indent=2), encoding="utf-8")


if __name__ == "__main__":
    main()
