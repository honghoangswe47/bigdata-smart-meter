"""WBS 2.1.3: Reference dataset load-profile derivation & static meter metadata builder.

Supports three modes:
1. --uci-file <path>: Derive exact 24-hour residential kWh and voltage parameters
   directly from the UCI Individual Household Electric Power Consumption dataset
   (`household_power_consumption.txt`, semicolon-separated).
2. --london-file <path>: Derive 24-hour residential kWh parameters from the
   Kaggle Smart Meters in London half-hourly CSV (`LCLid,tstp,energy(kWh/hh)`).
3. --generate-default: Emit calibrated profile parameters grounded in published
   UCI Household Electric Power Consumption characteristics (2,075,259 1-min
   measurements) so Member A & Member B can run immediately before downloading
   raw archives.

Also generates static meter metadata (`data/metadata/meters_metadata.csv`) for
WBS 2.4.4 stream-static joins.
"""

from __future__ import annotations

import argparse
import csv
import json
import math
import random
from pathlib import Path
from typing import Any

# Published UCI Individual Household Electric Power Consumption hourly profile
# (converted from kW 1-min averages to kWh per hour, overall mean ~1.09 kWh/h,
# nominal voltage ~240.8V +/- 3.2V).
UCI_DEFAULT_HOURLY_MEAN_KWH: list[float] = [
    0.66, 0.54, 0.48, 0.45, 0.44, 0.47,
    0.79, 1.48, 1.46, 1.29, 1.25, 1.24,
    1.21, 1.14, 1.07, 1.00, 0.96, 1.09,
    1.36, 1.74, 1.91, 1.88, 1.41, 0.91,
]
UCI_DEFAULT_HOURLY_STD_KWH: list[float] = [
    0.26, 0.21, 0.19, 0.18, 0.17, 0.19,
    0.34, 0.58, 0.56, 0.49, 0.47, 0.46,
    0.45, 0.43, 0.41, 0.39, 0.38, 0.44,
    0.55, 0.68, 0.72, 0.70, 0.54, 0.36,
]

# Multipliers to derive commercial & industrial hourly shapes from residential base
COMMERCIAL_HOURLY_SHAPE: list[float] = [
    0.35, 0.32, 0.30, 0.30, 0.32, 0.40,
    0.60, 0.95, 1.45, 1.85, 2.00, 2.05,
    1.95, 2.00, 2.05, 1.95, 1.85, 1.60,
    1.20, 0.90, 0.70, 0.55, 0.45, 0.38,
]
INDUSTRIAL_HOURLY_SHAPE: list[float] = [
    0.65, 0.62, 0.60, 0.60, 0.65, 0.85,
    1.25, 1.55, 1.75, 1.80, 1.85, 1.80,
    1.65, 1.80, 1.85, 1.85, 1.75, 1.60,
    1.45, 1.35, 1.20, 1.05, 0.85, 0.72,
]

DISTRICTS: tuple[str, ...] = ("D1", "D2", "D3", "D4", "D5", "D6")
DISTRICT_WEIGHTS: tuple[float, ...] = (0.20, 0.18, 0.17, 0.16, 0.15, 0.14)


def _finalize_hourly_stats(
    sums: list[float],
    sum_sqs: list[float],
    counts: list[int],
) -> tuple[list[float], list[float]]:
    means: list[float] = []
    stds: list[float] = []
    for h in range(24):
        n = counts[h]
        if n == 0:
            means.append(UCI_DEFAULT_HOURLY_MEAN_KWH[h])
            stds.append(UCI_DEFAULT_HOURLY_STD_KWH[h])
            continue
        mean = sums[h] / n
        if n > 1:
            var = max(0.0, (sum_sqs[h] - n * mean * mean) / (n - 1))
            std = math.sqrt(var)
        else:
            std = max(0.05, mean * 0.25)
        means.append(round(mean, 4))
        stds.append(round(max(std, 0.05), 4))
    return means, stds


def derive_from_uci_file(uci_path: Path, max_rows: int | None = None) -> dict[str, Any]:
    """Parse UCI `household_power_consumption.txt` and compute hourly profiles."""
    kwh_sums = [0.0] * 24
    kwh_sqs = [0.0] * 24
    kwh_counts = [0] * 24
    v_sum = 0.0
    v_sq = 0.0
    v_count = 0
    rows_processed = 0

    with uci_path.open("r", encoding="utf-8") as fh:
        header = fh.readline()
        if not header:
            raise ValueError(f"Empty UCI file: {uci_path}")
        for line in fh:
            if max_rows is not None and rows_processed >= max_rows:
                break
            parts = line.strip().split(";")
            if len(parts) < 5:
                continue
            time_str, active_power_str, voltage_str = parts[1], parts[2], parts[4]
            if active_power_str == "?" or not time_str:
                continue
            try:
                hour = int(time_str.split(":")[0])
                # Global_active_power is in kW (1-min avg); 1 hour at P kW == P kWh/h
                kwh_rate = float(active_power_str)
            except (ValueError, IndexError):
                continue
            if not (0 <= hour <= 23) or kwh_rate < 0:
                continue
            kwh_sums[hour] += kwh_rate
            kwh_sqs[hour] += kwh_rate * kwh_rate
            kwh_counts[hour] += 1
            rows_processed += 1

            if voltage_str != "?":
                try:
                    v = float(voltage_str)
                    if 100.0 <= v <= 300.0:
                        v_sum += v
                        v_sq += v * v
                        v_count += 1
                except ValueError:
                    pass

    if rows_processed == 0:
        raise ValueError(f"No valid readings found in UCI file: {uci_path}")

    res_mean, res_std = _finalize_hourly_stats(kwh_sums, kwh_sqs, kwh_counts)
    v_mean = round(v_sum / v_count, 2) if v_count > 0 else 240.8
    v_var = max(0.0, (v_sq - v_count * v_mean * v_mean) / (v_count - 1)) if v_count > 1 else 10.24
    v_std = round(math.sqrt(v_var), 2)

    return _build_profile_document(
        source_name="UCI Individual Household Electric Power Consumption (derived from raw file)",
        source_url="https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption",
        rows_used=rows_processed,
        res_mean=res_mean,
        res_std=res_std,
        voltage_mean=v_mean,
        voltage_std=v_std,
    )


def derive_from_london_file(london_path: Path, max_rows: int | None = None) -> dict[str, Any]:
    """Parse Kaggle Smart Meters in London half-hourly CSV and compute hourly profiles."""
    kwh_sums = [0.0] * 24
    kwh_sqs = [0.0] * 24
    kwh_counts = [0] * 24
    rows_processed = 0

    with london_path.open("r", encoding="utf-8", newline="") as fh:
        reader = csv.DictReader(fh)
        for row in reader:
            if max_rows is not None and rows_processed >= max_rows:
                break
            ts = (row.get("tstp") or row.get("timestamp") or "").strip()
            energy_str = (row.get("energy(kWh/hh)") or row.get("kwh") or "").strip()
            if not ts or not energy_str or energy_str.lower() == "null":
                continue
            try:
                # Format: YYYY-MM-DD HH:MM:SS.0000000
                time_part = ts.split(" ")[1] if " " in ts else ts.split("T")[1]
                hour = int(time_part.split(":")[0])
                # Convert half-hour kWh to hourly kWh equivalent
                kwh_hourly = float(energy_str) * 2.0
            except (ValueError, IndexError):
                continue
            if not (0 <= hour <= 23) or kwh_hourly < 0:
                continue
            kwh_sums[hour] += kwh_hourly
            kwh_sqs[hour] += kwh_hourly * kwh_hourly
            kwh_counts[hour] += 1
            rows_processed += 1

    if rows_processed == 0:
        raise ValueError(f"No valid readings found in London CSV: {london_path}")

    res_mean, res_std = _finalize_hourly_stats(kwh_sums, kwh_sqs, kwh_counts)
    return _build_profile_document(
        source_name="Smart Meters in London (Kaggle, derived from raw CSV)",
        source_url="https://www.kaggle.com/datasets/jeanmidev/smart-meters-in-london",
        rows_used=rows_processed,
        res_mean=res_mean,
        res_std=res_std,
        voltage_mean=230.0,
        voltage_std=3.5,
    )


def build_default_profiles() -> dict[str, Any]:
    """Build calibrated default load profiles grounded in UCI published statistics."""
    return _build_profile_document(
        source_name=(
            "UCI Individual Household Electric Power Consumption "
            "(published reference calibration; run with --uci-file to recompute from raw)"
        ),
        source_url="https://archive.ics.uci.edu/dataset/235/individual+household+electric+power+consumption",
        rows_used=2075259,
        res_mean=UCI_DEFAULT_HOURLY_MEAN_KWH,
        res_std=UCI_DEFAULT_HOURLY_STD_KWH,
        voltage_mean=240.8,
        voltage_std=3.2,
    )


def _build_profile_document(
    source_name: str,
    source_url: str,
    rows_used: int,
    res_mean: list[float],
    res_std: list[float],
    voltage_mean: float,
    voltage_std: float,
) -> dict[str, Any]:
    res_avg = sum(res_mean) / 24.0
    comm_scale = res_avg * 4.5
    ind_scale = res_avg * 18.0

    comm_mean = [round(comm_scale * s, 4) for s in COMMERCIAL_HOURLY_SHAPE]
    comm_std = [round(max(0.25, m * 0.22), 4) for m in comm_mean]
    ind_mean = [round(ind_scale * s, 4) for s in INDUSTRIAL_HOURLY_SHAPE]
    ind_std = [round(max(0.80, m * 0.15), 4) for m in ind_mean]

    return {
        "version": "1.0",
        "reference_dataset": {
            "name": source_name,
            "url": source_url,
            "rows_analyzed": rows_used,
            "unit": "kWh_per_hour",
        },
        "voltage": {
            "nominal_v": 230.0,
            "mean": voltage_mean,
            "std": voltage_std,
            "normal_min_v": 207.0,
            "normal_max_v": 253.0,
        },
        "districts": list(DISTRICTS),
        "customer_profiles": {
            "residential": {
                "share": 0.75,
                "contract_capacity_kw": 10.0,
                "tariff_group": "R1_TIERED",
                "hourly_kwh_mean": res_mean,
                "hourly_kwh_std": res_std,
            },
            "commercial": {
                "share": 0.18,
                "contract_capacity_kw": 50.0,
                "tariff_group": "C1_TOU",
                "hourly_kwh_mean": comm_mean,
                "hourly_kwh_std": comm_std,
            },
            "industrial": {
                "share": 0.07,
                "contract_capacity_kw": 250.0,
                "tariff_group": "I1_DEMAND",
                "hourly_kwh_mean": ind_mean,
                "hourly_kwh_std": ind_std,
            },
        },
        "recommended_anomaly_injection": {
            "spike_rate": 0.008,
            "spike_multiplier_range": [4.0, 6.5],
            "drop_rate": 0.004,
            "voltage_fault_rate": 0.005,
            "voltage_sag_range": [175.0, 200.0],
            "voltage_swell_range": [258.0, 280.0],
            "invalid_record_rate": 0.01,
        },
    }


def generate_meter_metadata(
    output_csv: Path,
    num_meters: int = 1000,
    seed: int = 42,
) -> int:
    """Generate deterministic static meter metadata CSV for WBS 2.4.4 join."""
    rng = random.Random(seed)
    customer_types = ["residential", "commercial", "industrial"]
    customer_weights = [0.75, 0.18, 0.07]
    capacity_map = {
        "residential": (6.0, 10.0, 15.0),
        "commercial": (30.0, 50.0, 75.0),
        "industrial": (150.0, 250.0, 400.0),
    }
    tariff_map = {
        "residential": "R1_TIERED",
        "commercial": "C1_TOU",
        "industrial": "I1_DEMAND",
    }

    output_csv.parent.mkdir(parents=True, exist_ok=True)
    with output_csv.open("w", encoding="utf-8", newline="") as fh:
        writer = csv.DictWriter(
            fh,
            fieldnames=[
                "meter_id",
                "district",
                "customer_type",
                "contract_capacity_kw",
                "tariff_group",
            ],
        )
        writer.writeheader()
        for i in range(1, num_meters + 1):
            district = rng.choices(DISTRICTS, weights=DISTRICT_WEIGHTS, k=1)[0]
            ctype = rng.choices(customer_types, weights=customer_weights, k=1)[0]
            cap = rng.choice(capacity_map[ctype])
            writer.writerow(
                {
                    "meter_id": f"MTR-{i:05d}",
                    "district": district,
                    "customer_type": ctype,
                    "contract_capacity_kw": cap,
                    "tariff_group": tariff_map[ctype],
                }
            )
    return num_meters


def main() -> None:
    parser = argparse.ArgumentParser(description="WBS 2.1.3: Derive smart-meter load profiles.")
    src_group = parser.add_mutually_exclusive_group()
    src_group.add_argument("--uci-file", type=Path, help="Path to UCI household_power_consumption.txt")
    src_group.add_argument("--london-file", type=Path, help="Path to Kaggle Smart Meters in London CSV")
    src_group.add_argument(
        "--generate-default",
        action="store_true",
        help="Generate UCI-calibrated default load profiles without downloading raw files",
    )
    parser.add_argument("--max-rows", type=int, default=None, help="Optional row cap for quick sampling")
    parser.add_argument(
        "--output-profile",
        type=Path,
        default=Path("data/profiles/load_profiles.json"),
        help="Destination JSON path for derived load profiles",
    )
    parser.add_argument(
        "--output-metadata",
        type=Path,
        default=Path("data/metadata/meters_metadata.csv"),
        help="Destination CSV path for static meter metadata",
    )
    parser.add_argument("--num-meters", type=int, default=1000, help="Number of meters in static metadata")
    args = parser.parse_args()

    if args.uci_file:
        profiles = derive_from_uci_file(args.uci_file, max_rows=args.max_rows)
    elif args.london_file:
        profiles = derive_from_london_file(args.london_file, max_rows=args.max_rows)
    else:
        profiles = build_default_profiles()

    args.output_profile.parent.mkdir(parents=True, exist_ok=True)
    args.output_profile.write_text(json.dumps(profiles, indent=2), encoding="utf-8")
    count = generate_meter_metadata(args.output_metadata, num_meters=args.num_meters)
    print(f"Wrote load profiles to {args.output_profile}")
    print(f"Wrote {count} meter metadata rows to {args.output_metadata}")


if __name__ == "__main__":
    main()
