"""WBS 2.4.5: Hybrid real-time anomaly detection (rolling z-score + threshold rules).

Supports two execution patterns sharing one alert schema:
1. `detect_anomalies_rolling_batch`: True per-meter rolling mean/stddev via Spark
   Window (`rowsBetween(-lookback, -1)`) with cold-start fallback to hourly load
   profiles from WBS 2.1.3. Used in batch tests and inside `foreachBatch` via
   `StatefulRollingAnomalyDetector`.
2. `detect_anomalies_streaming`: Pure declarative Spark Structured Streaming
   anomaly detector using broadcast hourly profile baselines + voltage/drop/capacity
   thresholds (zero stateful window overhead).
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Callable

from pyspark.sql import DataFrame, SparkSession, Window, functions as F

from src.common.rules import (
    CAPACITY_EXCEED_FACTOR,
    DEFAULT_MIN_ROLLING_SAMPLES,
    DEFAULT_ROLLING_LOOKBACK,
    DEFAULT_ZSCORE_THRESHOLD,
    HIGH_SEVERITY_ZSCORE,
    MIN_STD_EPSILON,
    VOLTAGE_HIGH_ANOMALY,
    VOLTAGE_LOW_ANOMALY,
    ZERO_DROP_EXPECTED_MIN_KWH,
    ZERO_DROP_KWH_THRESHOLD,
)
from src.common.schemas import build_profile_baseline_rows, get_profile_baseline_schema


def load_profile_baselines(spark: SparkSession, profiles_path: str | Path) -> DataFrame:
    """Load WBS 2.1.3 load_profiles.json into a broadcastable hourly baseline DataFrame."""
    data = json.loads(Path(profiles_path).read_text(encoding="utf-8"))
    rows = build_profile_baseline_rows(data)
    return spark.createDataFrame(rows, schema=get_profile_baseline_schema())


def _attach_profile_baselines(df: DataFrame, profile_baseline_df: DataFrame | None) -> DataFrame:
    if profile_baseline_df is None:
        return (
            df.withColumn("profile_expected_kwh", F.lit(None).cast("double"))
            .withColumn("profile_expected_std", F.lit(None).cast("double"))
        )

    base_cols = df
    if "hour_of_day" not in base_cols.columns:
        base_cols = base_cols.withColumn("hour_of_day", F.hour(F.col("event_time")))
    if "customer_type" not in base_cols.columns:
        base_cols = base_cols.withColumn("customer_type", F.lit("residential"))

    return base_cols.join(
        F.broadcast(
            profile_baseline_df.select(
                "customer_type",
                "hour_of_day",
                "profile_expected_kwh",
                "profile_expected_std",
            )
        ),
        on=["customer_type", "hour_of_day"],
        how="left",
    )


def _build_anomaly_alerts_df(
    scored_df: DataFrame,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Convert a DataFrame with `expected_kwh`, `expected_std`, `baseline_source` into alert rows."""
    has_cap = "contract_capacity_kw" in scored_df.columns
    cap_col = F.col("contract_capacity_kw") if has_cap else F.lit(None).cast("double")
    max_interval_kwh = cap_col * F.lit((interval_minutes / 60.0) * CAPACITY_EXCEED_FACTOR)

    z_expr = F.when(
        F.col("expected_kwh").isNotNull()
        & F.col("expected_std").isNotNull()
        & (F.col("expected_std") >= F.lit(MIN_STD_EPSILON)),
        (F.col("kwh") - F.col("expected_kwh")) / F.col("expected_std"),
    ).otherwise(F.lit(None).cast("double"))

    with_z = scored_df.withColumn("z_score", F.round(z_expr, 4))

    voltage_alert = (
        F.when(
            F.col("voltage") < F.lit(VOLTAGE_LOW_ANOMALY),
            F.struct(
                F.lit("voltage_sag").alias("anomaly_type"),
                F.when(F.col("voltage") < F.lit(195.0), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.lit(None).cast("double").alias("alert_z_score"),
                F.concat(
                    F.lit("voltage "),
                    F.round(F.col("voltage"), 2).cast("string"),
                    F.lit(f"V below {VOLTAGE_LOW_ANOMALY:.1f}V"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("voltage") > F.lit(VOLTAGE_HIGH_ANOMALY),
            F.struct(
                F.lit("voltage_swell").alias("anomaly_type"),
                F.when(F.col("voltage") > F.lit(265.0), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.lit(None).cast("double").alias("alert_z_score"),
                F.concat(
                    F.lit("voltage "),
                    F.round(F.col("voltage"), 2).cast("string"),
                    F.lit(f"V above {VOLTAGE_HIGH_ANOMALY:.1f}V"),
                ).alias("reason"),
            ),
        )
    )

    kwh_alert = (
        F.when(
            F.col("expected_kwh").isNotNull()
            & (F.col("expected_kwh") >= F.lit(ZERO_DROP_EXPECTED_MIN_KWH))
            & (F.col("kwh") <= F.lit(ZERO_DROP_KWH_THRESHOLD)),
            F.struct(
                F.lit("sudden_zero_drop").alias("anomaly_type"),
                F.lit("high").alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("near-zero kWh ("),
                    F.round(F.col("kwh"), 4).cast("string"),
                    F.lit(") vs expected "),
                    F.round(F.col("expected_kwh"), 2).cast("string"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("z_score").isNotNull() & (F.col("z_score") >= F.lit(z_threshold)),
            F.struct(
                F.lit("consumption_spike").alias("anomaly_type"),
                F.when(F.col("z_score") >= F.lit(HIGH_SEVERITY_ZSCORE), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("z-score "),
                    F.round(F.col("z_score"), 2).cast("string"),
                    F.lit(f" >= {z_threshold:.1f} (expected "),
                    F.round(F.col("expected_kwh"), 2).cast("string"),
                    F.lit(" kWh)"),
                ).alias("reason"),
            ),
        )
        .when(
            F.col("z_score").isNotNull() & (F.col("z_score") <= F.lit(-z_threshold)),
            F.struct(
                F.lit("consumption_drop").alias("anomaly_type"),
                F.when(F.abs(F.col("z_score")) >= F.lit(HIGH_SEVERITY_ZSCORE), F.lit("high"))
                .otherwise(F.lit("medium"))
                .alias("severity"),
                F.col("z_score").alias("alert_z_score"),
                F.concat(
                    F.lit("z-score "),
                    F.round(F.col("z_score"), 2).cast("string"),
                    F.lit(f" <= -{z_threshold:.1f} (expected "),
                    F.round(F.col("expected_kwh"), 2).cast("string"),
                    F.lit(" kWh)"),
                ).alias("reason"),
            ),
        )
    )

    capacity_alert = F.when(
        cap_col.isNotNull() & (cap_col > F.lit(0.0)) & (F.col("kwh") > max_interval_kwh),
        F.struct(
            F.lit("capacity_exceeded").alias("anomaly_type"),
            F.lit("high").alias("severity"),
            F.lit(None).cast("double").alias("alert_z_score"),
            F.concat(
                F.lit("kWh "),
                F.round(F.col("kwh"), 2).cast("string"),
                F.lit(" exceeds contract limit "),
                F.round(max_interval_kwh, 2).cast("string"),
            ).alias("reason"),
        ),
    )

    alerts_arr = F.filter(
        F.array(voltage_alert, kwh_alert, capacity_alert),
        lambda item: item.isNotNull(),
    )

    return (
        with_z.withColumn("_alerts", alerts_arr)
        .filter(F.size(F.col("_alerts")) > 0)
        .withColumn("_alert", F.explode(F.col("_alerts")))
        .select(
            F.col("meter_id"),
            F.col("district"),
            F.coalesce(F.col("customer_type"), F.lit("unknown")).alias("customer_type"),
            F.col("event_time"),
            F.col("kwh"),
            F.col("voltage"),
            F.round(F.col("expected_kwh"), 4).alias("expected_kwh"),
            F.round(F.col("expected_std"), 4).alias("expected_std"),
            F.col("baseline_source"),
            F.col("_alert.anomaly_type").alias("anomaly_type"),
            F.col("_alert.severity").alias("severity"),
            F.col("_alert.alert_z_score").alias("z_score"),
            F.col("_alert.reason").alias("reason"),
            F.current_timestamp().alias("detected_at"),
        )
    )


def detect_anomalies_streaming(
    enriched_df: DataFrame,
    profile_baseline_df: DataFrame,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Declarative streaming anomaly detector using broadcast hourly profiles + thresholds."""
    scored = (
        _attach_profile_baselines(enriched_df, profile_baseline_df)
        .withColumn("expected_kwh", F.col("profile_expected_kwh"))
        .withColumn("expected_std", F.col("profile_expected_std"))
        .withColumn("baseline_source", F.lit("hourly_profile"))
    )
    return _build_anomaly_alerts_df(scored, z_threshold=z_threshold, interval_minutes=interval_minutes)


def detect_anomalies_rolling_batch(
    batch_df: DataFrame,
    profile_baseline_df: DataFrame | None = None,
    z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
    rolling_lookback: int = DEFAULT_ROLLING_LOOKBACK,
    min_rolling_samples: int = DEFAULT_MIN_ROLLING_SAMPLES,
    interval_minutes: float = 60.0,
) -> DataFrame:
    """Compute per-meter rolling z-score + threshold anomalies on a static/micro-batch DataFrame.

    Uses the previous `rolling_lookback` readings per meter (`rowsBetween(-lookback, -1)`).
    Falls back to hourly load-profile baselines during meter cold start (< min_rolling_samples).
    """
    with_profiles = _attach_profile_baselines(batch_df, profile_baseline_df)

    # Preceding readings only (-lookback .. -1) so a spike does not contaminate its own baseline
    meter_win = (
        Window.partitionBy("meter_id")
        .orderBy("event_time")
        .rowsBetween(-int(rolling_lookback), -1)
    )

    with_rolling = (
        with_profiles.withColumn("_roll_count", F.count("kwh").over(meter_win))
        .withColumn("_roll_mean", F.avg("kwh").over(meter_win))
        .withColumn("_roll_std", F.stddev_samp("kwh").over(meter_win))
    )

    use_rolling = (
        (F.col("_roll_count") >= F.lit(int(min_rolling_samples)))
        & F.col("_roll_std").isNotNull()
        & (F.col("_roll_std") >= F.lit(MIN_STD_EPSILON))
    )

    scored = (
        with_rolling.withColumn(
            "expected_kwh",
            F.when(use_rolling, F.col("_roll_mean")).otherwise(F.col("profile_expected_kwh")),
        )
        .withColumn(
            "expected_std",
            F.when(use_rolling, F.col("_roll_std")).otherwise(F.col("profile_expected_std")),
        )
        .withColumn(
            "baseline_source",
            F.when(use_rolling, F.lit("rolling_meter"))
            .when(F.col("profile_expected_kwh").isNotNull(), F.lit("hourly_profile"))
            .otherwise(F.lit("threshold_only")),
        )
    )

    if "_is_current_batch" in scored.columns:
        scored = scored.filter(F.col("_is_current_batch"))

    return _build_anomaly_alerts_df(scored, z_threshold=z_threshold, interval_minutes=interval_minutes)


class StatefulRollingAnomalyDetector:
    """Maintains bounded per-meter recent history across micro-batches for foreachBatch."""

    def __init__(
        self,
        profile_baseline_df: DataFrame | None,
        sink_fn: Callable[[DataFrame, int], None],
        z_threshold: float = DEFAULT_ZSCORE_THRESHOLD,
        rolling_lookback: int = DEFAULT_ROLLING_LOOKBACK,
        min_rolling_samples: int = DEFAULT_MIN_ROLLING_SAMPLES,
        interval_minutes: float = 60.0,
    ) -> None:
        self.profile_baseline_df = profile_baseline_df
        self.sink_fn = sink_fn
        self.z_threshold = z_threshold
        self.rolling_lookback = rolling_lookback
        self.min_rolling_samples = min_rolling_samples
        self.interval_minutes = interval_minutes
        self._history_df: DataFrame | None = None

    def process_batch(self, batch_df: DataFrame, batch_id: int) -> None:
        if batch_df.isEmpty():
            return

        current = batch_df.withColumn("_is_current_batch", F.lit(True))
        if self._history_df is not None:
            combined = self._history_df.withColumn("_is_current_batch", F.lit(False)).unionByName(
                current, allowMissingColumns=True
            )
        else:
            combined = current

        alerts_df = detect_anomalies_rolling_batch(
            combined,
            profile_baseline_df=self.profile_baseline_df,
            z_threshold=self.z_threshold,
            rolling_lookback=self.rolling_lookback,
            min_rolling_samples=self.min_rolling_samples,
            interval_minutes=self.interval_minutes,
        )
        self.sink_fn(alerts_df, batch_id)

        # Keep only the latest `rolling_lookback` readings per meter to bound memory
        rank_win = Window.partitionBy("meter_id").orderBy(F.col("event_time").desc())
        keep_cols = [c for c in batch_df.columns if c != "_is_current_batch"]
        new_history = (
            combined.select(*keep_cols)
            .withColumn("_rn", F.row_number().over(rank_win))
            .filter(F.col("_rn") <= F.lit(self.rolling_lookback))
            .drop("_rn")
            .localCheckpoint(eager=True)
        )
        self._history_df = new_history
