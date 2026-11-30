"""Canonical data schemas shared across Kafka input, static metadata, and outputs.

PySpark StructType definitions are lazily imported so pure-Python modules and
non-Spark unit tests work cleanly without requiring a local JVM.
"""

from __future__ import annotations

from typing import Any

# Interface 1: Kafka topic owned by Member A, consumed by Member B
KAFKA_TOPIC: str = "meter-readings"
KAFKA_INPUT_FIELDS: tuple[str, ...] = ("meter_id", "timestamp", "kWh", "voltage", "district")

# Static meter metadata table joined in WBS 2.4.4
METADATA_FIELDS: tuple[str, ...] = (
    "meter_id",
    "district",
    "customer_type",
    "contract_capacity_kw",
    "tariff_group",
)

# Interface 2: Canonical Elasticsearch index / Parquet dataset names
INDEX_ENRICHED_READINGS: str = "meter-readings-enriched"
INDEX_SAMPLED_READINGS: str = "meter-readings-sampled"
INDEX_METER_WINDOWS: str = "meter-window-aggregates"
INDEX_DISTRICT_WINDOWS: str = "district-window-aggregates"
INDEX_ANOMALY_ALERTS: str = "meter-anomaly-alerts"
INDEX_INVALID_READINGS: str = "meter-readings-invalid"
# Missing-readings alerts share the alert schema; the name matches the `meter-anomaly-alerts*` pattern.
INDEX_MISSING_ALERTS: str = "meter-anomaly-alerts-missing"

# `--outputs` names -> datasets they start (contract: docs/interface_contract.md)
OUTPUT_DATASETS: dict[str, tuple[str, ...]] = {
    "enriched": (INDEX_ENRICHED_READINGS,),
    "sampled": (INDEX_SAMPLED_READINGS,),
    "invalid": (INDEX_INVALID_READINGS,),
    "meter_windows": (INDEX_METER_WINDOWS,),
    "district_windows": (INDEX_DISTRICT_WINDOWS,),
    "anomalies": (INDEX_ANOMALY_ALERTS, INDEX_MISSING_ALERTS),
}
ALL_OUTPUTS: tuple[str, ...] = tuple(OUTPUT_DATASETS)


def parse_outputs(value: str | None) -> tuple[str, ...]:
    """Parse a comma list such as 'enriched,anomalies' (or 'all') into output names."""
    if value is None or not str(value).strip() or str(value).strip().lower() == "all":
        return ALL_OUTPUTS
    names = tuple(dict.fromkeys(v.strip() for v in str(value).split(",") if v.strip()))
    unknown = [n for n in names if n not in OUTPUT_DATASETS]
    if unknown:
        raise ValueError(f"Unknown outputs {unknown}; choose from {', '.join(ALL_OUTPUTS)} or 'all'")
    if not names:
        raise ValueError("At least one output is required")
    return names


def build_profile_baseline_rows(
    load_profiles: dict[str, Any],
    interval_seconds: float = 3600.0,
) -> list[dict[str, Any]]:
    """Flatten load_profiles.json into hourly rows for Spark broadcast joins.

    Profiles are kWh per hour; mean and std are scaled by interval_seconds / 3600 so
    they compare directly with a reading's per-interval energy (contract C1).
    """
    if interval_seconds is None or float(interval_seconds) <= 0:
        raise ValueError(f"interval_seconds must be positive, got {interval_seconds}")
    scale = float(interval_seconds) / 3600.0
    rows: list[dict[str, Any]] = []
    customer_profiles = load_profiles.get("customer_profiles", {})
    voltage_cfg = load_profiles.get("voltage", {})
    v_mean = float(voltage_cfg.get("mean", 230.0))
    v_std = float(voltage_cfg.get("std", 3.5))

    for customer_type, cfg in customer_profiles.items():
        hourly_mean = cfg["hourly_kwh_mean"]
        hourly_std = cfg["hourly_kwh_std"]
        if len(hourly_mean) != 24 or len(hourly_std) != 24:
            raise ValueError(f"Profile '{customer_type}' must have 24 hourly values")
        for hour in range(24):
            rows.append(
                {
                    "customer_type": str(customer_type),
                    "hour_of_day": int(hour),
                    "profile_expected_kwh": float(hourly_mean[hour]) * scale,
                    "profile_expected_std": float(hourly_std[hour]) * scale,
                    "profile_voltage_mean": v_mean,
                    "profile_voltage_std": v_std,
                }
            )
    return rows


def get_raw_reading_schema():
    """PySpark schema matching the Kafka JSON payload (WBS 2.1.2)."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType(
        [
            StructField("meter_id", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("kWh", DoubleType(), True),
            StructField("voltage", DoubleType(), True),
            StructField("district", StringType(), True),
        ]
    )


def get_metadata_schema():
    """PySpark schema for static meter metadata CSV/Parquet (WBS 2.4.4)."""
    from pyspark.sql.types import DoubleType, StringType, StructField, StructType

    return StructType(
        [
            StructField("meter_id", StringType(), False),
            StructField("district", StringType(), True),
            StructField("customer_type", StringType(), True),
            StructField("contract_capacity_kw", DoubleType(), True),
            StructField("tariff_group", StringType(), True),
        ]
    )


def get_profile_baseline_schema():
    """PySpark schema for hourly load-profile baselines (WBS 2.1.3 -> 2.4.5)."""
    from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

    return StructType(
        [
            StructField("customer_type", StringType(), False),
            StructField("hour_of_day", IntegerType(), False),
            StructField("profile_expected_kwh", DoubleType(), False),
            StructField("profile_expected_std", DoubleType(), False),
            StructField("profile_voltage_mean", DoubleType(), False),
            StructField("profile_voltage_std", DoubleType(), False),
        ]
    )
